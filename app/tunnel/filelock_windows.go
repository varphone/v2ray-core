//go:build windows

package tunnel

// lockAdminFile is a no-op on Windows; the administrative files are primarily
// used on server platforms with POSIX advisory locking.
func lockAdminFile(path string) (func(), error) {
	return func() {}, nil
}
