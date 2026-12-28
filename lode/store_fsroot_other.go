//go:build !unix

package lode

// rootStoreSupported says whether NewFSRoot opens a store here. On Windows an os.Root opens files
// without delete sharing, so a reader would block a CompareAndSwap from replacing the pointer. On
// js and plan9 a root does not keep its directory across a rename of the path to it, and on
// wasip1 the runtime decides, so no root is guaranteed to keep it.
const rootStoreSupported = false
