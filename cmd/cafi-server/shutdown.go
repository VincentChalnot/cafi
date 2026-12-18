package main

// serveAndJoin runs serve. A stop request makes serve return nil while the
// shutdown sequence (cancelling the workers and waiting for them to settle
// their leases) is still running in another goroutine: the command must not
// return, and so exit, before done is closed. When serve fails by itself nothing
// else would run that sequence, so abort does.
func serveAndJoin(serve func() error, done <-chan struct{}, abort func()) error {
	if err := serve(); err != nil {
		abort()
		return err
	}
	<-done
	return nil
}
