//go:build !unix

package lode

// rootStoreSupported says whether NewFSRoot opens a store here. On Windows an os.Root opens files
// without delete sharing, so a reader would block a CompareAndSwap from replacing the pointer. On
// js, plan9 and wasip1 a root does not keep its directory across a rename of the path to it.
const rootStoreSupported = false
