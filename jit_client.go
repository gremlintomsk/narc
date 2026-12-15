package main

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Run as a prestart sidecar. Only this process gets a workload identity.
// Accept one local consumer before asking GitHub to create a registration.
func handoff(ctx context.Context) error {
	dir := os.Getenv("NOMAD_ALLOC_DIR")
	secrets := os.Getenv("NOMAD_SECRETS_DIR")
	if dir == "" || secrets == "" {
		return errors.New("missing allocation directories")
	}
	der, err := base64.StdEncoding.DecodeString(os.Getenv("NOMAD_META_narc_tls"))
	if err != nil {
		return errors.New("invalid JIT trust anchor")
	}
	trust, err := serverTrust(der)
	if err != nil {
		return err
	}
	client := &http.Client{CheckRedirect: noRedirect, Timeout: 40 * time.Second, Transport: &http.Transport{TLSClientConfig: trust, DisableKeepAlives: true}}
	socket := filepath.Join(dir, "tmp", "narc.sock")
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
	if err != nil {
		return err
	}
	if err = os.Chmod(socket, 0600); err != nil {
		ln.Close()
		return err
	}
	stop := context.AfterFunc(ctx, func() { ln.Close() })
	c, err := ln.AcceptUnix()
	stop()
	ln.Close() // unlink the socket before admitting any workflow code
	if err != nil {
		return err
	}
	timeout, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	err = sendRegistration(timeout, c, client, secrets, os.Getenv("NOMAD_META_runner_name"), os.Getenv("NOMAD_META_narc_target"))
	c.Close()
	if err != nil {
		return err
	}
	// Nomad stops the sidecar when the main task exits.
	<-ctx.Done()
	return nil
}

func sendRegistration(ctx context.Context, c net.Conn, client *http.Client, dir, name, target string) error {
	for {
		// Both the address and the JWT can change while the controller restarts.
		addr, _ := readSecretFile(filepath.Join(dir, "jit-address"))
		token, _ := readSecretFile(filepath.Join(dir, "jit.jwt"))
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			// Native service discovery can return an unbracketed IPv6 address.
			i := strings.LastIndexByte(addr, ':')
			if i > 0 {
				host, port = addr[:i], addr[i+1:]
			}
		}
		if net.ParseIP(host) != nil && token != "" && port != "" && strings.Trim(port, "0123456789") == "" {
			addr = net.JoinHostPort(host, port)
			req, err := http.NewRequestWithContext(ctx, "POST", "https://"+addr+"/v1/jit", nil)
			if err != nil {
				return errors.New("bad JIT endpoint")
			}
			req.Header.Set("Authorization", "Bearer "+token)
			req.Header.Set("X-Runner-Name", name)
			req.Header.Set("X-Runner-Target", target)
			resp, err := client.Do(req)
			if err == nil {
				if resp.StatusCode == http.StatusOK {
					defer resp.Body.Close()
					body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
					if err != nil || len(body) == 0 || int64(len(body)) != resp.ContentLength {
						return errors.New("invalid JIT response")
					}
					c.SetWriteDeadline(time.Now().Add(5 * time.Second))
					if _, err = c.Write(append(body, '\n')); err != nil {
						return errors.New("JIT handoff failed")
					}
					return nil
				}
				resp.Body.Close()
				if resp.StatusCode != http.StatusServiceUnavailable && resp.StatusCode != http.StatusUnauthorized {
					return fmt.Errorf("JIT request rejected (HTTP %d)", resp.StatusCode)
				}
			}
		}
		select {
		case <-ctx.Done():
			return errors.New("JIT handoff timeout")
		case <-time.After(3 * time.Second):
		}
	}
}
