---
created: 2026-04-21
---
**This mostly contains random notes taken during development. Ignore Origin references for each note, mostly used for linking in my main Obsidian vault**

## 261130-1200 file creation
removed the logic that creates the file in file manager, in the `get_or_open` method - this way, when attempting to access file that does not exist on disk, we get an actual error, not a silent creation.
also implemented the file creation method on the file manager -> this is sort of a one time operation that is called from a higher level, this time I won't be routing it through the buffer manager, since the buffer has virtually no use for any of it.
the file will be created empty/uninitialized, it will be the job of the caller to initialize it with a first page/a header/etc -> the file manager is unaware of those things so it does not place anything in there.

## 261024-1259 sys tables & catalog
Went through how to actually implement the sys tables: create them at first startup, load them at every startup after that, and keep their contents cached in memory as proper structs (`Table`, `Index`, `Constraint`, `Database`, plus the existing `Schema`), not as `Row`s.

**Sys operations: operators or services?**
In Java, loading the sys tables at startup just built a `HeapScan` operator and ran it like any user query. Same idea for creating them. Long term I still lean towards that, since it means the heap insert logic only lives in the `HeapInsert` operator and not in a separate copy that only knows about the sys tables. But we don't have a query engine yet, so for now the startup/system logic does it "manually" with a few basic operator-like functions (scan, insert, delete, init file). Once the real operators exist, the internals get replaced and the API stays.

**Heap layout**
Pretty close to Java. The header is at page 0. For a heap it lists the directory pages (for a B+tree it will just point to the root). Directory pages list the data pages and their free space. We store page numbers, not offsets, since offset = page number * 4096. The next page ID is the max of all known page IDs (header, every directory page, every data page) + 1. You have to remember the directory pages here, otherwise a new data page can get the same ID as the last directory page. The heap is capped by how many directory pages fit in the header. Could chain directory pages instead, but heaps aren't the priority, clustered tables are.
Storage only creates empty files and allocates pages. The heap layer decides page 0 is the header and page 1 is the first directory. Header and directory rows use fixed internal schemas, so they have to be decoded in engine, not storage.

**Startup without WAL**
A `CREATE TABLE` is a bunch of separate writes (file, header, directory, `sys.tables` row, `sys.schemas` rows, ...). Kill the server in the middle and the next startup finds a mess. Repairing that properly needs WAL + recovery, so for now: orphan files and orphan db folders are deleted with a warning (I'd rather not put overwrite logic in file creation, since it won't be in the final product), and anything else is fatal, so wipe the data dir. If that gets annoying, maybe a temporary diagnostic mode at startup that asks in the CLI what to do with the broken rows. Not doing that unless I really need it.

**Catalog: copy or shared?**
Shared. A connection should see the latest catalog, and a copy goes stale as soon as someone else runs DDL. The entries are immutable `Arc`s that DDL replaces, so a running query keeps its own `Arc` even if the table gets dropped, and readers only lock long enough to clone. Once we have transactions, only *when* the swap happens changes (on commit). Rough idea for later: each connection gets a `ConnectionContext` with references to the shared state it needs.

**Still open**
- PK in `sys.schemas`: an `is_pk` flag (not enough to rebuild key order), a nullable `pk_pos`, or nothing and derive it from the clustered index in `sys.indexes`
- whether `StorageManager` stays generic over the file manager
- which engine parts are free functions and which are structs with state, decided per component

#### Origin
- grill-me session `2026-10-24 sys tables implementation`

---

## 261011-1050 Additional AI
Also added some skills to help me write requirements for the functionality - mostly a grill me type thing which will generate the actual reqs, along with a skill that will propose test cases based on those reqs (black box testing) + one that will propose test cases (full or one-liners) based on actual implementation to cover edge cases (white box) + one skill to implement the test cases documented in there. 
None should alter the codebase in any way (actual codebase I mean). Each step gated by some manual review.
requirements stored in `/docs/reqs.md`, test cases in `docs/testcases.md`.
Did a trial run for the `Schema` component - after some adjusting it generated ok reqs and tests. Actually found some issues and gaps in implementation.

#### Origin
- [[26-7]] 261011-1050 p38

---
## 261010-0935 AI
created several skills for agents to help with some of the more boring/uninteresting tasks: maintaining technical docs, writing basic test cases, doing occasional reviews, checking for test gaps, tech debt, other maintenance stuff. mostly to allow me to focus on writing code instead of doing all of those

#### Origin
- [[26-7]] 261010-0935 p34

---
## 260501-1304 schema builder
for the `Schema` struct (and inner field structs), instead of exposing the constructors directly, I created a `SchemaBuilder` which allows you to create the `Schema` one field at a time, without the need to provide the data as the actual structs, but as raw values instead (column name as string, etc.). 

#### Origin
- [[26-4]] 260501-1304 p223

---
## 260428-1720 schemas
The goal behind a schema struct is to easily offer a way of defining the list of columns, along with their types and any other relevant metadata.
One of the more important aspects: how do we handle object IDs? In Java, we used integers for every globally counted object (like tables and indexes), but strings for every internally counted object (column): table `users` had (global) `table_id = 5`, but the first column (called `userid`) had `column_id = "users_0"`.
This was done mostly so that, when we do a join on several tables, in the select list we can easily determine which column is which based on the ID alone (if we had used only locally identifiable numbers, e.g. 0, 1, 2, etc., without prefixing it with the table name, doing `select u.id, p.id from users u inner join posts p on u.id = p.id` would have resulted in columns `u.id (column_id = 0) and p.id (column_id = 0)` being selected -> both selected columns would have had the same ID, since they are not globally unique).
Therefore, we chose to prefix the `column_id` with a unique identifier of the table, to ensure that the second part (the actual column ID, which is realistically just the index of the column in the column list) is unique globally as well. We chose table name instead of table id was done mostly cause it made viewing the raw schema (e.g. in the sys tables/execution plans) easier than by using only numerical IDs

**Proposal for TRDB**
For TRDB we could do it the nicer way and use the actual table ID instead of the table name.
Create a `ColumnId` struct containing `OwnerId: int, ObjectId: int` and combine basically table ID with index of column.
Also define an `ObjectId` type that maps to a `u16` for now, to standardize the same data type for all IDs.
=> a ColumnId will be 4 bytes
Also considered creating a `SchemaEntryMetadata` struct to group all schema entry related metadata (is primary key, position), but for now it seems to make little sense, so we'll keep the same choice as in the Java version (keep these flags in the `SchemaEntry` struct).

---
## 260219-1533 file paths
have to decide where to store in memory the fully resolved paths to the files. Two options:
- file catalog stores relative paths (e.g. `/db1/table1.tbl`) and file manager stores the base path to the `DATA_DIR`,  then they are combined when opening a file
- file catalog stores full path, file manager does not store anything
#### Chosen approach
I think the best approach for now would be is to keep the file manager dump => it should not know about any path internally, but rather only react by reading/writing when requested

---
## 260218-1840 changes to server client implementation
Initial test implementation had the client close the connection after the first query - changed it so that the client loops as well. Also made quite a lot of changes to the server, the most important being:
- server now runs in a loop in the `client_handle` method, to be able to read data multiple times from the same socket
- separate the read and write channels for the client connection - not fully needed right now, but will help once we are able to stream the result back to the client.
#### Origin
- [[26-4]] 260218-1840 p25

---
## 260218-1727 tokio select!
The `select!` macro can be used to run multiple concurrent branches, returning when the first completes and cancelling the remaining ones.
**Use case:** in the main function, running the server functions that await for connections and start the processing of incoming queries + a branch to wait for a `SIGTERM`. If the program receives a shutdown request, it will enter this branch, complete the future and stop processing new requests. Part of the graceful shutdown flow.
#### Origin
- [[26-4]] 260218-1727 p25

---
## 260218-1308 testing, cfg and buffer
Testing race conditions is tricky - I don't think I need to cover all of them in the buffer tests, but at least a few of them.
### Options considered
- rewriting the buffer in the tests module (by hiding it behind a trait) with extra hooks and gates
	- + very granular control
	- + no pollution of the main implementation
	- - code duplication
- using a lib like `loom`
	- + can cover all (or almost all) scenarios automatically
	- - kinda tricky to setup, a bit overkill
### Middle ground
- `use` statement decorated with `#[cfg(test)]`
- add a field in buffer to hold a `Barrier`, hide it behind `#[cfg(test)]` (field declaration + ctor + setter)
- add a pause method that is only under `#[cfg(test)]`
	- an `if wait` on the barrier, hidden behind `#[cfg(test)]`
	- under non-test env, empty body
	- method decorated with `inline always`
	- method called at stopping points
	- since this is decorated with both cfg test and inline, the compiler should remove it for non-test builds, since the method body itself will be empty for those scenarios
example of usage:
```rust
#[cfg(test)]  
impl<F: FileManager> BufferManager<F> {    
    #[inline(always)]  
    fn test_pause(&self) {  
        #[cfg(test)]  
        if let Some(b) = &self.hooks.get() {  
            b.wait();  
        }  
        // non-test: nothing  
    }   
}
```
#### Origin
- [[26-4]] 260218-1308 p24

---
## 260214-1854 client-server
As I said in **260214-1852 small reorg of crates**, split the client and the server. Made them communicate via a TCP socket, the client sending the request to the server and getting back a response. Some notes here:
- currently client does not send query as there is no query processor
- server only sends back a single row
- server waits for the worker thread to finish before it starts streaming back the results
	- ideally here, the server should start streaming results as soon as it gets them, even if more are coming from the worker
	- need to define a `MAX_PACKET_SIZE` for this and fill a packet, ship it and repeat until the worker signals `DONE`
- ideally the two binaries will only have one shared reference, the one defining the TCP protocol
	- client should depend on nothing else (from the engine)
- long way to go, but so far looking good

### Origin
- [[26-4]] 260214-1854 p11

---
## 260214-1852 small reorg of crates
I introduced the `trdbcmd` binary, basically the CLI client - I created the binary crate under `src/apps`. I also moved the main server binary there - it looks ok this way, `/crates` will only contains libraries used by the engine

### Origin
- [[26-4]] 260214-1852 p11

---
## 260213-2043 async
Started implementing all of this async + threads part in TRDB, seems to be working? Also created a `trdbcmd` binary for the command line client, and did what was described earlier for the server - it starts a loop in which it awaits connections, handles the async connection asynchronously, waits on a semaphore for an available worker thread, then once available it moves the work there - the worker threads inserts a new row, reads it and returns it, the client handler sends it back over the TCP socket and closes the connection.
Some more debugging via logs is needed to ensure work is actually scheduled as expected, but I expect it works fine.

### Origin
- [[26-4]] 260213-2043 p7

---
## 260213-0633 async or threads
With threads, the OS can switch between them at any given time; with async, the switch only happens when one tasks yields control back to the executor

Where does this leave me for TRDB? TBH not 100% sure, the flow should be:
```
server starts -> configures state -> waits for connection
							                 |
								             \/
joins handle <-  triggers thread or  <-  accepts connection 
when done		task for connection   
```

Normally, this sounds like threads - a longer running set of operations that run in parallel. But would be nice if during I/O to give back the thread so it is not busy waiting

The best might be some combo? Use tokio to define a pool of threads that wait for connections and interact with the TCP stream. Once a connection is made, read the input async and then request the query to be executed on a thread from the blocking thread pool - each threat will handle 1 client request. The tokio thread can go back in the pool. The worker threads are blocking - they will wait on I/O while processing the query. There will be X worker threads and we will have a semaphore to limit the number of concurrent connections.

In theory we could do a SQL Server specific thing, where we have this cooperative approach where a thread will be returned back to the pool once a blocking I/O operation is encountered, but this is far more complex. This might be cool, but a bit overkill for now tbh. So we are fine with worker threads blocking during I/O, since each query will get its own thread.

**(Later)**
Did a small test project with this: the server does a `loop {listener.await}` then does `tokio::spawn` to call a `process_connection` async. In there, it reads the data from the stream waits on a semaphore for the number of concurrent workers and once it gains access calls `tokio::spawn_blocking` to run the actual worker operation.
This leaves the server able to receive as many connections in parallel as possible, but only process a given number of them.

### Origin
- [[26-4]] 260213-0633 p5

---
## 260205-1813 current flow for buffer manager, reasoning
The current flow is to have the buffer own the frames that store the pages, then handing out references to them. The refs, protected by a read or write guard, allow callers to interact with the page directly. 
Furthermore, the buffer will provide a frame when a new page is needed (rather than the caller creating the page) => this is actually quite nice.
This means that the caller is responsible for clearing out any possible remaining data on the page from the frame, as well as setting the appropriate fields. While this might seem annoying, I don't think the buffer should be responsible for dealing with the contents of the page.

Still unsure whether we need to notify the buffer that we are done with the updates to a page. We could just set it as dirty when obtaining a write reference and just assume that the caller has done this on purpose. Maybe for now, until we have the WAL and auto-flushing of dirty pages, we can notify the buffer to write it to disk and 
clear the dirty flag. 

### Origin
- [[26-3]] 260205-1813 p21

---
## 260203-1804 notes on storage
Some things about the storage module
- need to define ownership model for the 3 services
- most likely best approach is to have some *context* instance that holds there 3 actual instances
- then of of them can only use references/views into them
- storage manager should have, realistically, no internal state (except references to the other 2)
- for starters, context can be minimal: only creates those instances and owns them
- also decide who creates and owns the `FileCatalog`? in theory i think it should be the context
- so the context will look like this:
```
file_manager: Arc<F> where F: FileManager
buffer: Arc<BufferManager<F>>
storage: Arc<StorageManager>
file_catalog: Arc<FileCatalog>
```
- maybe use `Environment` instead of `Context`, since context can mean for a request, while this is long lived
- look into where do we store this env? so that it really is long lived?
	- for now, just place it in the binary and we will see

### Origin 
- [[26-3]] 260203-1804 p14