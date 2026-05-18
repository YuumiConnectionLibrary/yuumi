package yuumi

import (
	"context"
	"os"
	"os/exec"
)

/**
 * Runner gestisce il ciclo di vita del binario C++ (Core).
 */
type Runner struct {
	BinaryPath string
	PipeName   string
	OnCrash    func(error)
	cmd        *exec.Cmd
}

/**
 * Start lancia il binario Core e ne monitora l'esecuzione in background.
 */
func (r *Runner) Start(ctx context.Context) error {
	// Passiamo il nome della pipe come argomento al binario C++
	r.cmd = exec.CommandContext(ctx, r.BinaryPath, "--yuumi-pipe", r.PipeName)
	
	// Redirezioniamo Stdout/Stderr per il debugging
	r.cmd.Stdout = os.Stdout
	r.cmd.Stderr = os.Stderr

	if err := r.cmd.Start(); err != nil {
		return err
	}

	// Avvia goroutine di monitoraggio
	go func() {
		err := r.cmd.Wait()
		if err != nil && r.OnCrash != nil {
			r.OnCrash(err)
		}
	}()

	return nil
}

/**
 * Stop termina il processo Core in modo pulito.
 */
func (r *Runner) Stop() error {
	if r.cmd != nil && r.cmd.Process != nil {
		return r.cmd.Process.Signal(os.Interrupt)
	}
	return nil
}

/**
 * GetPID restituisce il PID del processo lanciato.
 */
func (r *Runner) GetPID() int {
	if r.cmd != nil && r.cmd.Process != nil {
		return r.cmd.Process.Pid
	}
	return 0
}
