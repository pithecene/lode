//go:build !(unix || wasip1)

package lode

// rootStoreSupported says whether NewFSRoot opens a store here. On Windows an os.Root opens files
// without delete sharing, so a reader would block a CompareAndSwap from replacing the pointer. On
// js and plan9 an os.Root holds only its directory's name, which a rename redirects.
const rootStoreSupported = false
