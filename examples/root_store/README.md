# Root Store — A Filesystem Store Through a Held Directory

This example opens a filesystem store with `lode.NewFSRoot` on a directory
that `os.OpenRoot` holds, and hands it to a root with `lode.Use`. The store
resolves every key through that root, so after the directory's path is
renamed, its writes still land in the directory that the root opened.

The caller owns the `*os.Root`: it keeps the root open while it uses the
store, and closes it afterwards. Outside the Unix platforms (Windows, js, plan9,
wasip1), `NewFSRoot` returns an error that matches `errors.ErrUnsupported`, and the example
says so.

Run with `go run ./examples/root_store`.
