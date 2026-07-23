package yuumi

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
)

const defaultLogFileName = "engine.log"

type Runner struct {
	BinaryPath string
	Args       []string
	LogPath    string
	OnCrash    func(error)

	cmd *exec.Cmd
}

func (r *Runner) Start(ctx context.Context) error {
	logPath := r.LogPath
	if logPath == "" {
		logPath = filepath.Join(filepath.Dir(r.BinaryPath), defaultLogFileName)
	}

	r.cmd = exec.CommandContext(ctx, r.BinaryPath, r.Args...)
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("open engine log %q: %w", logPath, err)
	}
	r.cmd.Stdout = logFile
	r.cmd.Stderr = logFile

	if err := r.cmd.Start(); err != nil {
		_ = logFile.Close()
		return fmt.Errorf("start engine process: %w", err)
	}

	go func() {
		err := r.cmd.Wait()
		_ = logFile.Close()
		if err != nil && r.OnCrash != nil {
			r.OnCrash(err)
		}
	}()
	return nil
}

func (r *Runner) Stop() error {
	if r.cmd == nil || r.cmd.Process == nil {
		return nil
	}
	if err := r.cmd.Process.Signal(os.Interrupt); err != nil {
		return r.cmd.Process.Kill()
	}
	return nil
}

func (r *Runner) GetPID() int {
	if r.cmd == nil || r.cmd.Process == nil {
		return 0
	}
	return r.cmd.Process.Pid
}

/*
 * runner.go: Optional application convenience outside the Yuumi Client API contract.
 * - Starts an arbitrary engine command and captures its output without prescribing engine flags.
 * - Leaves endpoint name, token handoff, restart decisions, and process policy to the application.
 * - Has no protocol meaning and requires no equivalent helper in an engine SDK.
 */
