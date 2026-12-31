# Writes and commits

A batch becomes one segment and one snapshot. Nothing is visible to readers until one conditional write of `root.json` wins.

## Write path

<figure>
  <img src="../assets/diagrams/write-path.png" width="720" height="550" alt="The writer validates the batch, keeps the last line per id, and resolves ids in the current segments. It then builds one Puffin segment and writes native .del files for replaced and deleted documents. Both feed the metadata write of manifests and a snapshot. The commit swaps root.json. If it wins, the batch is published. If it loses, the writer resolves ids again.">
</figure>

Nothing is visible until the swap of `root.json` wins. A writer that dies earlier leaves files nobody references, and `gc` removes them. Memory holds ids only while planning, and the segment build stays within a budget (`heap_mib`, default 256 MiB) that does not grow with document sizes or index size.

## Writer steps

The write path in order: plan (stream the batch once, validate every line, keep the last line per id), head and check (read the root, refuse a batch id not greater than `spock.last-batch-id` unless forced), resolve (look each id up in every segment), build (stream the batch again into one segment), upload and commit (upload the segment and native delete file, then swap the root; on a lost swap, go back to the head check).

## Commit protocol

<figure>
  <img src="../assets/diagrams/commit-protocol.png" width="720" height="638" alt="Messages from writer to storage: GET root.json at version N with its ETag, PUT the segment and native .del files, PUT a uniquely named metadata file, then PUT root.json at version N+1 with If-Match set to the ETag. If the condition holds, storage answers 200 and the batch is committed. If another writer moved the root, it answers 412, and the writer re-reads and retries.">
</figure>

<figure>
  <img src="../assets/diagrams/root-swap.png" width="720" height="462" alt="How each store handles root.json. On S3, create is a PUT with If-None-Match: *, swap is a PUT with If-Match and the ETag where 412 or 409 is a conflict, and read is a GET. On local disk, create fails if the file exists, swap takes a lock, compares the version, writes and fsyncs a temporary file, renames it, and fsyncs the directory, and read needs no lock because rename is atomic.">
</figure>

All data and metadata files have unique names, so no write collides.

- A losing writer's metadata file is never referenced, and `gc` removes it.
- If a commit fails with an unclear error, the writer reads the root again: if it names its snapshot, the commit won. If the root did not move, it waits one second and reads once more, because a timed-out conditional PUT can land late.
- The local CAS is correct across processes on one host. It is not for network file systems.

<figure>
  <img src="../assets/diagrams/write-races.png" width="720" height="484" alt="Writer against writer: the loser re-resolves ids and rewrites delete files, or exits with lost race, code 3, if its batch id is no longer greater. Writer against merge: the loser of the swap rebases, and a merge redoes its work if a merged segment got a new delete file. Reader against anyone: readers never write, and a view's files are immutable until expire and gc run.">
</figure>

## Batch format

A batch is one file: `.jsonl`, `.jsonl.gz`, or standard input. The first line decides the format.

=== "JSONL"

    ```json
    {"op":"upsert","id":"a1","title":"Iceberg on S3","body":"Tables without a catalog.","url":"https://example.com/a1","fields":{"lang":"en","year":2026}}
    {"op":"delete","id":"a0"}
    ```

    - `id`, `title`, `body` and `url` are strings. `id` is not empty.
    - `fields` is an object of flat values (string, number or bool). They become exact-match attributes.
    - Unknown keys and blank lines are errors.

=== "_bulk"

    ```json
    {"index":{"_id":"a1"}}
    {"title":"Iceberg on S3","body":"Tables without a catalog.","url":"https://example.com/a1","lang":"en","year":2026}
    {"delete":{"_id":"a0"}}
    ```

    - A file whose first line is an OpenSearch bulk action (`index`, `create`, `delete`) is read as `_bulk` NDJSON.
    - `title`, `body` and `url` are document fields. Every other key becomes an attribute.
    - `update` is rejected.

The whole batch is validated before anything is written, and the first bad line is reported by number. For one `id`, the last line wins. An upsert replaces the whole document, and deleting a missing `id` is not an error.
