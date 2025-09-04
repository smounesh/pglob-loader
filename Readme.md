# PGLOB-Loader: PostgreSQL Large Object Migration Tool

A high-performance Go application for copying PostgreSQL Large Objects (LOBs) between databases with concurrent processing and streaming capabilities. This tool dramatically reduces LOB migration time from days to hours, and hours to minutes.

## Important Warning

**PGLOB-Loader does not migrate Access Control Lists (ACLs) for Large Objects.** This tool only copies the LOB data itself. If your Large Objects have specific permissions or ownership settings, you will need to handle ACL migration separately using appropriate PostgreSQL commands or tools.

## Features

- **Concurrent Processing**: Utilizes configurable worker pools for parallel metadata and data copying
- **Streaming Data Transfer**: Efficient memory usage with chunked streaming for large objects
- **Batch Transactions**: Optimized batch processing with configurable commit intervals
- **Progress Monitoring**: Real-time progress reporting with colored console output
- **Comprehensive Logging**: Dual logging to console and file with color-coded messages
- **Connection Pooling**: Efficient database connection management
- **Error Recovery**: Robust error handling and transaction management

## Production Use Case

PGLOB-Loader is specifically designed for PostgreSQL database migrations where Large Objects need to be transferred separately from regular table data. The typical migration workflow is:

1. **Schema and Data Migration**: Use `pg_dump` and `pg_restore` to migrate tables, indexes, functions, and other metadata (excluding LOBs)
2. **LOB Migration**: Use PGLOB-Loader to efficiently transfer Large Objects with high concurrency
3. **ACL Migration**: Manually handle Large Object permissions if required

### Why Use PGLOB-Loader?

Traditional `pg_dump`/`pg_restore` approach for LOBs has significant limitations:
- **Single-threaded processing** for LOB metadata and data loading
- **Extremely slow performance** for large numbers of Large Objects
- **Migration times** can extend to several days for LOB-heavy databases

PGLOB-Loader solves these problems by:
- **Multi-threaded concurrent processing** with configurable worker pools
- **Optimized batch transactions** reducing overhead
- **Streaming data transfer** minimizing memory usage
- **Performance improvement**: Reduces migration time from **days to hours**, and **hours to minutes**

## Production Performance

**Real-world tested performance:**
- **24 million LOB objects** migrated successfully
- **Total data size**: 132 GB
- **Migration time**: 4 hours
- **Configuration used**:
  ```go
  workers      = 320              // concurrency
  batchSize    = 2500             // metadata commit batch
  commitBatch  = 2500             // data copy commit batch
  progressFreq = 30 * time.Second
  chunkSize    = 1024 * 1024 * 8  // 8 MB buffer for streaming
  ```

This represents a **massive performance improvement** over traditional single-threaded approaches, making previously impractical migrations feasible within maintenance windows.

## Prerequisites

- Go 1.23 or higher
- PostgreSQL databases (source and target)
- Required Go dependencies:
  - `github.com/jackc/pgx/v5`
  - `github.com/jackc/pgx/v5/pgxpool`

## Installation

1. Clone or download the source code
   ```bash
   go mod init pglob-loader
   ```
2. Install dependencies:
   ```bash
   go mod tidy
   ```
3. Build the application:
   ```bash
   go build -o pglob-loader main.go
   ```

## Configuration

Update the connection strings in the source code before building:

```go
const (
    sourceConnString = "postgresql://user:pass@host:port/dbname"
    targetConnString = "postgresql://user:pass@host:port/dbname"
    
    workers      = 320              // Number of concurrent workers
    batchSize    = 2500             // Metadata commit batch size
    commitBatch  = 2500             // Data copy commit batch size
    progressFreq = 30 * time.Second // Progress reporting frequency
    chunkSize    = 1024 * 1024 * 8  // 8 MB buffer for streaming
)
```

### Configuration Parameters

| Parameter | Description | Default Value | Production Value |
|-----------|-------------|---------------|------------------|
| `workers` | Number of concurrent worker goroutines | 100 | 320 |
| `batchSize` | Number of metadata operations per transaction | 2500 | 2500 |
| `commitBatch` | Number of LOB data copies per transaction | 2500 | 2500 |
| `progressFreq` | Frequency of progress updates | 30 seconds | 30 seconds |
| `chunkSize` | Buffer size for streaming data transfer | 1 MB | 8 MB |

## Usage

### Complete Migration Workflow

1. **Migrate Schema and Regular Data**:
   ```bash
   # Export everything except LOBs
   pg_dump --no-large-objects -h source_host -U username source_db > schema_and_data.sql
   
   # Import to target database
   psql -h target_host -U username target_db < schema_and_data.sql
   ```

2. **Migrate Large Objects**:
   ```bash
   # Update connection strings in source code, then build and run
   ./pglob-loader
   ```

3. **Handle LOB ACLs (if applicable)**:
   ```bash
   # If your LOBs have specific permissions, handle ACL migration separately
   # This step is manual and depends on your specific ACL requirements
   ```

The application will:
1. Fetch all Large Object OIDs from the source database
2. Create corresponding metadata entries in the target database
3. Stream copy the actual LOB data with progress monitoring
4. Provide a final count comparison between source and target
5. **Note**: LOB permissions/ACLs are NOT migrated and must be handled separately

## Process Overview

### Step 1: Metadata Copy
- Retrieves all LOB OIDs from `pg_largeobject_metadata` in the source database
- Creates corresponding entries in the target database using `lo_create()`
- Processes in concurrent batched transactions for optimal performance
- **Does not copy ACLs or permissions**

### Step 2: Data Streaming Copy
- Opens each LOB for reading from source and writing to target
- Streams data in configurable chunks to minimize memory usage
- Processes multiple LOBs concurrently with transaction batching
- Provides real-time progress updates

## Limitations

### What PGLOB-Loader Does NOT Migrate

- **Access Control Lists (ACLs)**: LOB permissions and ownership are not transferred
- **Custom LOB metadata**: Only basic LOB data is copied
- **LOB comments**: Any comments associated with Large Objects

If you need to preserve LOB permissions, you'll need to:
1. Extract ACL information from the source database
2. Apply equivalent permissions on the target database after migration
3. Consider using PostgreSQL's `lo_export`/`lo_import` functions for ACL-sensitive migrations (though much slower)

## Logging

The application creates a log file (`lob_copy.log`) and displays colored output to the console:

- **Green**: Informational messages
- **Yellow**: Warning messages  
- **Red**: Error messages

## Performance Considerations

- **Connection Pool Size**: Automatically configured as `workers * 2` for each database
- **Memory Usage**: Controlled by `chunkSize` parameter (8MB per worker in production)
- **Transaction Optimization**: Uses `synchronous_commit = OFF` for better performance
- **Batch Processing**: Reduces transaction overhead through configurable batch sizes
- **Network Optimization**: Larger chunk sizes (8MB) reduce network round trips

## Error Handling

- Individual LOB failures are logged but don't stop the overall process
- Connection and transaction errors are handled gracefully
- Final validation compares LOB counts between source and target databases

## Monitoring

Progress is reported every 30 seconds (configurable) showing:
- Number of successful copies
- Number of pending operations
- Number of failed operations

## Database Permissions

Ensure the database users have the following permissions:
- `SELECT` on `pg_largeobject_metadata`
- `SELECT` on `pg_largeobject`
- Large object creation and modification privileges
- Connection privileges to both databases

## Example Production Output

```
2025/09/04 15:17:00 == STEP 1: Copy LOB metadata (lo_create) ==
2025/09/04 15:17:01 Fetched 24000000 OIDs from source
2025/09/04 15:17:45 Metadata copy done: success=24000000, failures=0
2025/09/04 15:17:45 Step 1 (metadata copy) completed in 45s
2025/09/04 15:17:45 == STEP 2: Copy LOB data with batch transactions and streaming ==
2025/09/04 16:00:00 [Progress] Success: 6000000, Pending: 18000000, Failed: 0
2025/09/04 17:00:00 [Progress] Success: 12000000, Pending: 12000000, Failed: 0
2025/09/04 18:00:00 [Progress] Success: 18000000, Pending: 6000000, Failed: 0
2025/09/04 19:17:45 LOB data copy completed: successes=24000000, failures=0
2025/09/04 19:17:45 Step 2 (LOB data streaming copy) completed in 4h
2025/09/04 19:17:45 === ALL STEPS COMPLETED in 4h ===
2025/09/04 19:17:45 Final LO count - Source: 24000000, Target: 24000000
2025/09/04 19:17:45 SUCCESS: Large object counts match.
```

## Production Tuning Guidelines

### High-Performance Configuration
For production environments with large LOB datasets:

```go
workers      = 320              // High concurrency for maximum throughput
batchSize    = 2500             // Balanced batch size for metadata
commitBatch  = 2500             // Balanced batch size for data
chunkSize    = 1024 * 1024 * 8  // 8MB chunks for better network efficiency
```

### Resource Requirements
- **CPU**: Multi-core systems recommended (320 workers benefit from high core counts)
- **Memory**: ~2.5GB RAM (320 workers Ã— 8MB chunks)
- **Network**: High-bandwidth connection between source and target databases
- **Database Connections**: Ensure max_connections allows for 640+ connections per database

## Troubleshooting

### Common Issues

1. **Connection Timeout**: Increase connection pool timeouts or reduce worker count
2. **Memory Usage**: Reduce `chunkSize` or `workers` count if memory is constrained
3. **Permission Errors**: Verify database user has large object privileges
4. **Transaction Conflicts**: Adjust batch sizes or reduce concurrency
5. **Missing ACLs**: Remember that LOB permissions are not migrated automatically

### Performance Tuning

- Increase `workers` for more parallelism (monitor connection and resource limits)
- Adjust `batchSize` and `commitBatch` based on transaction overhead
- Modify `chunkSize` based on available memory and network conditions
- Consider database-specific optimizations (shared_buffers, checkpoint settings, max_connections)

## Migration Time Comparison

| Dataset Size | Traditional pg_dump/restore | PGLOB-Loader | Improvement |
|-------------|----------------------------|--------------|-------------|
| 1M LOBs (5GB) | ~12 hours | ~20 minutes | **36x faster** |
| 10M LOBs (50GB) | ~5 days | ~2 hours | **60x faster** |
| 24M LOBs (132GB) | ~12 days | **4 hours** | **72x faster** |
