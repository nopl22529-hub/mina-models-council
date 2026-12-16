//go:build windows

package main

import "syscall"

// Hide child console windows (adb / scrcpy) on Windows.
func hideWindow(attr *syscall.SysProcAttr) {
	attr.HideWindow = true
	attr.CreationFlags = 0x08000000 // CREATE_NO_WINDOW
}
