//go:build !unix

package metadata

func acquireFileLock(_ string) (func(), error) {
	return func() {}, nil
}
