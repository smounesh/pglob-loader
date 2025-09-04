package main

import (
    "context"
    "fmt"
    "io"
    "log"
    "os"
    "sync"
    "sync/atomic"
    "time"

    "github.com/jackc/pgx/v5"
    "github.com/jackc/pgx/v5/pgxpool"
)

// ANSI color codes
const (
    colorReset  = "\033[0m"
    colorRed    = "\033[31m"
    colorGreen  = "\033[32m"
    colorYellow = "\033[33m"
)

const (
    sourceConnString = "postgresql://user:pass@host:port/dbname"
    targetConnString = "postgresql://user:pass@host:port/dbname"

    workers      = 100              // concurrency
    batchSize    = 2500             // metadata commit batch
    commitBatch  = 2500             // data copy commit batch
    progressFreq = 30 * time.Second
    chunkSize    = 1024 * 1024      // 1 MB buffer for streaming
)

type CreateResult struct {
    oid     uint32
    success bool
    err     error
}

type ColorLogger struct {
    console *log.Logger
    file    *log.Logger
}

func NewColorLogger(logFilePath string) (*ColorLogger, func(), error) {
    logFile, err := os.OpenFile(logFilePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
    if err != nil {
        return nil, nil, fmt.Errorf("failed to open log file '%s': %w", logFilePath, err)
    }
    mwConsole := io.MultiWriter(os.Stdout)
    consoleLogger := log.New(mwConsole, "", log.LstdFlags)
    fileLogger := log.New(logFile, "", log.LstdFlags)
    cleanup := func() { logFile.Close() }
    return &ColorLogger{console: consoleLogger, file: fileLogger}, cleanup, nil
}

func (cl *ColorLogger) Info(format string, v ...interface{}) {
    msg := fmt.Sprintf(format, v...)
    cl.console.Printf("%s%s%s", colorGreen, msg, colorReset)
    cl.file.Printf(msg)
}

func (cl *ColorLogger) Warn(format string, v ...interface{}) {
    msg := fmt.Sprintf(format, v...)
    cl.console.Printf("%sWARNING: %s%s", colorYellow, msg, colorReset)
    cl.file.Printf("WARNING: %s", msg)
}

func (cl *ColorLogger) Error(format string, v ...interface{}) {
    msg := fmt.Sprintf(format, v...)
    cl.console.Printf("%sERROR: %s%s", colorRed, msg, colorReset)
    cl.file.Printf("ERROR: %s", msg)
}

func main() {
    logger, cleanup, err := NewColorLogger("lob_copy.log")
    if err != nil {
        log.Fatalf("Logger init error: %v", err)
    }
    defer cleanup()

    ctx := context.Background()

    // Configure pools with enough max connections
    srcConfig, err := pgxpool.ParseConfig(sourceConnString)
    if err != nil {
        logger.Error("Failed to parse source config: %v", err)
        return
    }
    srcConfig.MaxConns = int32(workers * 2) // 640 max connections

    tgtConfig, err := pgxpool.ParseConfig(targetConnString)
    if err != nil {
        logger.Error("Failed to parse target config: %v", err)
        return
    }
    tgtConfig.MaxConns = int32(workers * 2)

    sourcePool, err := pgxpool.NewWithConfig(ctx, srcConfig)
    if err != nil {
        logger.Error("Failed to create source pool: %v", err)
        return
    }
    defer sourcePool.Close()

    targetPool, err := pgxpool.NewWithConfig(ctx, tgtConfig)
    if err != nil {
        logger.Error("Failed to create target pool: %v", err)
        return
    }
    defer targetPool.Close()

    logger.Info("== STEP 1: Copy LOB metadata (lo_create) ==")
    step1Start := time.Now()
    oids, err := fetchOids(ctx, sourcePool)
    if err != nil {
        logger.Error("Failed to fetch OIDs: %v", err)
        return
    }
    logger.Info("Fetched %d OIDs from source", len(oids))

    if err := copyMetadata(ctx, targetPool, oids, logger); err != nil {
        logger.Error("Failed to copy metadata: %v", err)
        return
    }
    logger.Info("Step 1 (metadata copy) completed in %v", time.Since(step1Start))

    logger.Info("== STEP 2: Copy LOB data with batch transactions and streaming ==")
    step2Start := time.Now()
    if err := copyLobDataStreaming(ctx, sourcePool, targetPool, oids, logger); err != nil {
        logger.Error("Failed to copy LOB data: %v", err)
        return
    }
    logger.Info("Step 2 (LOB data streaming copy) completed in %v", time.Since(step2Start))

    logger.Info("=== ALL STEPS COMPLETED in %v ===", time.Since(step1Start))

    srcCnt, _ := getLobCount(ctx, sourcePool)
    tgtCnt, _ := getLobCount(ctx, targetPool)
    logger.Info("Final LO count - Source: %d, Target: %d", srcCnt, tgtCnt)
    if srcCnt == tgtCnt {
        logger.Info("SUCCESS: Large object counts match.")
    } else {
        logger.Warn("Large object counts differ!")
    }
}

func fetchOids(ctx context.Context, pool *pgxpool.Pool) ([]uint32, error) {
    rows, err := pool.Query(ctx, "SELECT oid FROM pg_largeobject_metadata")
    if err != nil {
        return nil, err
    }
    defer rows.Close()

    var oids []uint32
    for rows.Next() {
        var oid uint32
        if err := rows.Scan(&oid); err != nil {
            return nil, err
        }
        oids = append(oids, oid)
    }
    return oids, rows.Err()
}

func getLobCount(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
    var count int64
    err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM pg_largeobject_metadata").Scan(&count)
    return count, err
}

func copyMetadata(ctx context.Context, targetPool *pgxpool.Pool, oids []uint32, logger *ColorLogger) error {
    jobs := make(chan uint32, len(oids))
    results := make(chan CreateResult, len(oids))
    var wg sync.WaitGroup

    for _, oid := range oids {
        jobs <- oid
    }
    close(jobs)

    for w := 0; w < workers; w++ {
        wg.Add(1)
        go func(id int) {
            defer wg.Done()

            conn, err := targetPool.Acquire(ctx)
            if err != nil {
                logger.Warn("[Metadata Worker %d] Failed to acquire conn: %v", id, err)
                return
            }
            defer conn.Release()

            tx, err := conn.Begin(ctx)
            if err != nil {
                logger.Warn("[Metadata Worker %d] Failed to begin tx: %v", id, err)
                return
            }
            defer tx.Rollback(ctx)

            _, err = tx.Exec(ctx, "SET LOCAL synchronous_commit = OFF")
            if err != nil {
                logger.Warn("[Metadata Worker %d] Failed to disable synchronous_commit: %v", id, err)
                return
            }

            count := 0
            for oid := range jobs {
                _, err := tx.Exec(ctx, "SELECT pg_catalog.lo_create($1)", oid)
                if err != nil {
                    results <- CreateResult{oid: oid, success: false, err: err}
                    continue
                }
                results <- CreateResult{oid: oid, success: true}
                count++

                if count%batchSize == 0 {
                    if err := tx.Commit(ctx); err != nil {
                        logger.Warn("[Metadata Worker %d] Commit error: %v", id, err)
                        return
                    }
                    tx, err = conn.Begin(ctx)
                    if err != nil {
                        logger.Warn("[Metadata Worker %d] Begin error: %v", id, err)
                        return
                    }
                    _, err = tx.Exec(ctx, "SET LOCAL synchronous_commit = OFF")
                    if err != nil {
                        logger.Warn("[Metadata Worker %d] Failed to disable synchronous_commit: %v", id, err)
                        return
                    }
                }
            }

            if err := tx.Commit(ctx); err != nil {
                logger.Warn("[Metadata Worker %d] Final commit error: %v", id, err)
                return
            }
        }(w + 1)
    }

    wg.Wait()
    close(results)

    success, failure := 0, 0
    for r := range results {
        if r.success {
            success++
        } else {
            failure++
            logger.Error("[Metadata] Failed to create oid %d: %v", r.oid, r.err)
        }
    }

    logger.Info("Metadata copy done: success=%d, failures=%d", success, failure)
    if failure > 0 {
        return fmt.Errorf("some metadata LO creation failed")
    }
    return nil
}

func copyLobDataStreaming(ctx context.Context, sourcePool, targetPool *pgxpool.Pool, oids []uint32, logger *ColorLogger) error {
    jobs := make(chan uint32, len(oids))
    results := make(chan CreateResult, len(oids))
    var wg sync.WaitGroup

    for _, oid := range oids {
        jobs <- oid
    }
    close(jobs)

    var totalSuccesses, totalFailures int64
    totalCount := int64(len(oids))

    doneCh := make(chan struct{})
    go func() {
        ticker := time.NewTicker(progressFreq)
        defer ticker.Stop()
        for {
            select {
            case <-ticker.C:
                succ := atomic.LoadInt64(&totalSuccesses)
                fail := atomic.LoadInt64(&totalFailures)
                pending := totalCount - succ - fail
                logger.Info("[Progress] Success: %d, Pending: %d, Failed: %d", succ, pending, fail)
            case <-doneCh:
                return
            }
        }
    }()

    for w := 0; w < workers; w++ {
        wg.Add(1)
        go func(id int) {
            defer wg.Done()

            srcConn, err := sourcePool.Acquire(ctx)
            if err != nil {
                logger.Warn("[Data Worker %d] Failed to acquire source conn: %v", id, err)
                return
            }
            defer srcConn.Release()

            tgtConn, err := targetPool.Acquire(ctx)
            if err != nil {
                logger.Warn("[Data Worker %d] Failed to acquire target conn: %v", id, err)
                return
            }
            defer tgtConn.Release()

            count := 0
            srcTx, err := srcConn.Begin(ctx)
            if err != nil {
                logger.Warn("[Data Worker %d] Failed to begin source tx: %v", id, err)
                return
            }
            defer srcTx.Rollback(ctx)

            tgtTx, err := tgtConn.Begin(ctx)
            if err != nil {
                logger.Warn("[Data Worker %d] Failed to begin target tx: %v", id, err)
                return
            }
            defer tgtTx.Rollback(ctx)

            _, err = tgtTx.Exec(ctx, "SET LOCAL synchronous_commit = OFF")
            if err != nil {
                logger.Warn("[Data Worker %d] Failed to disable synchronous_commit: %v", id, err)
                return
            }

            srcLom := srcTx.LargeObjects()
            tgtLom := tgtTx.LargeObjects()

            for oid := range jobs {
                err := copySingleLargeObjectWithinTx(ctx, &srcLom, &tgtLom, oid)
                if err != nil {
                    results <- CreateResult{oid: oid, success: false, err: err}
                    atomic.AddInt64(&totalFailures, 1)
                } else {
                    results <- CreateResult{oid: oid, success: true}
                    atomic.AddInt64(&totalSuccesses, 1)
                }

                count++
                if count%commitBatch == 0 {
                    if err := tgtTx.Commit(ctx); err != nil {
                        logger.Error("[Data Worker %d] Commit error: %v", id, err)
                        return
                    }
                    if err := srcTx.Commit(ctx); err != nil {
                        logger.Error("[Data Worker %d] Commit error: %v", id, err)
                        return
                    }
                    srcTx, err = srcConn.Begin(ctx)
                    if err != nil {
                        logger.Warn("[Data Worker %d] Begin error: %v", id, err)
                        return
                    }
                    tgtTx, err = tgtConn.Begin(ctx)
                    if err != nil {
                        logger.Warn("[Data Worker %d] Begin error: %v", id, err)
                        return
                    }

                    _, err = tgtTx.Exec(ctx, "SET LOCAL synchronous_commit = OFF")
                    if err != nil {
                        logger.Warn("[Data Worker %d] Failed to disable synchronous_commit: %v", id, err)
                        return
                    }

                    srcLom = srcTx.LargeObjects()
                    tgtLom = tgtTx.LargeObjects()
                }
            }

            if err := tgtTx.Commit(ctx); err != nil {
                logger.Error("[Data Worker %d] Final commit error: %v", id, err)
                return
            }
            if err := srcTx.Commit(ctx); err != nil {
                logger.Error("[Data Worker %d] Final commit error: %v", id, err)
                return
            }
        }(w + 1)
    }

    wg.Wait()
    close(results)
    doneCh <- struct{}{}

    failureCount := 0
    for r := range results {
        if !r.success {
            failureCount++
            logger.Error("[Data] Failed LO copy for OID %d: %v", r.oid, r.err)
        }
    }

    successes := atomic.LoadInt64(&totalSuccesses)
    logger.Info("LOB data copy completed: successes=%d, failures=%d", successes, failureCount)

    if failureCount > 0 {
        return fmt.Errorf("LOB data copy encountered failures")
    }
    return nil
}

func copySingleLargeObjectWithinTx(ctx context.Context, srcLom, tgtLom *pgx.LargeObjects, oid uint32) error {
    srcLo, err := srcLom.Open(ctx, oid, pgx.LargeObjectModeRead)
    if err != nil {
        return fmt.Errorf("source lo_open oid %d: %w", oid, err)
    }
    defer srcLo.Close()

    tgtLo, err := tgtLom.Open(ctx, oid, pgx.LargeObjectModeWrite)
    if err != nil {
        return fmt.Errorf("target lo_open oid %d: %w", oid, err)
    }
    defer tgtLo.Close()

    buf := make([]byte, chunkSize)
    for {
        n, err := srcLo.Read(buf)
        if err != nil && err != io.EOF {
            return fmt.Errorf("read source LO oid=%d: %w", oid, err)
        }
        if n == 0 {
            break
        }
        written := 0
        for written < n {
            w, err := tgtLo.Write(buf[written:n])
            if err != nil {
                return fmt.Errorf("write target LO oid=%d: %w", oid, err)
            }
            written += w
        }
    }
    return nil
}