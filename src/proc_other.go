//go:build !windows

package main

import "syscall"

func hideWindow(attr *syscall.SysProcAttr) {}
