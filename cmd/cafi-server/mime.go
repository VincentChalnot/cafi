package main

import (
	"os/exec"

	"github.com/VincentChalnot/cafi/internal/scanner"
)

func detectMIME(path string) (string, error) { return scanner.DetectMIME(path) }

func lookPath(name string) (string, error) { return exec.LookPath(name) }
