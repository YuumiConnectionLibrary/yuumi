package yuumi

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
)

const defaultLogFileName = "server.log"
const defaultPipeFlag = "--yuumi-pipe"

type Runner struct {
	BinaryPath string

	PipeName string

	LogPath string

	PipeFlag string

	ExtraArgs []string

	OnCrash func(error)

	cmd *exec.Cmd
}

func (r *Runner) Start(ctx context.Context) error {
	pipeFlag := r.PipeFlag
	if pipeFlag == "" {
		pipeFlag = defaultPipeFlag
	}

	logPath := r.LogPath
	if logPath == "" {
		logPath = filepath.Join(filepath.Dir(r.BinaryPath), defaultLogFileName)
	}

	args := append([]string{pipeFlag, r.PipeName}, r.ExtraArgs...)
	r.cmd = exec.CommandContext(ctx, r.BinaryPath, args...)

	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("open log file %q: %w", logPath, err)
	}
	r.cmd.Stdout = logFile
	r.cmd.Stderr = logFile

	if err := r.cmd.Start(); err != nil {
		_ = logFile.Close()
		return err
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
	if r.cmd != nil && r.cmd.Process != nil {
		if err := r.cmd.Process.Signal(os.Interrupt); err != nil {
			return r.cmd.Process.Kill()
		}
		return nil
	}
	return nil
}

func (r *Runner) GetPID() int {
	if r.cmd != nil && r.cmd.Process != nil {
		return r.cmd.Process.Pid
	}
	return 0
}

/*
 * runner.go: Process lifecycle management for the C++ Yuumi server.
 * - Starts the external server binary with pipe flag wiring and optional extra args.
 * - Redirects server stdout/stderr to a log file in append mode.
 * - Stops the process with interrupt semantics and exposes the running PID when available.
 */
