//go:build unix

package lode

// rootStoreSupported says whether NewFSRoot opens a store here. On the Unix platforms an os.Root
// holds its directory open, so a rename of the path above it leaves the store's directory in
// place, and an open file never prevents a rename over it.
const rootStoreSupported = true
