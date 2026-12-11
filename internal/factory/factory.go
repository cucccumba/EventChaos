package factory

type CleanupFunc func() error

func noopCleanup() error {
	return nil
}
