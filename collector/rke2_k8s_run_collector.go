//go:build !noprocprocess
// +build !noprocprocess

package collector

import (
        "bufio"
        "fmt"
        "log/slog"
        "os"
        "path/filepath"
        "strconv"
        "strings"

        "github.com/prometheus/client_golang/prometheus"
)

const (
        rke2ProcessSubsystem = "rke2_process"
)

var (
        rke2ProcessFileMapping = map[string]string{
                "/var/lib/rancher/rke2/agent/pod-manifests/kube-apiserver.yaml":           "kube-apiserver",
                "/var/lib/rancher/rke2/agent/pod-manifests/kube-controller-manager.yaml":  "kube-controller-manager",
                "/var/lib/rancher/rke2/agent/pod-manifests/kube-scheduler.yaml":           "kube-scheduler",
                "/var/lib/rancher/rke2/agent/pod-manifests/cloud-controller-manager.yaml": "cloud-controller-manager",
                "/var/lib/rancher/rke2/agent/pod-manifests/etcd.yaml":                     "etcd",
                "/var/lib/rancher/rke2/agent/pod-manifests/kube-proxy.yaml":               "kube-proxy",
        }
)

type RKE2ProcessCollector struct {
        logger *slog.Logger
        descs  map[string]*prometheus.Desc
}

func init() {
        registerCollector("rke2_process", defaultDisabled, NewRKE2ProcessCollector)
}

func NewRKE2ProcessCollector(logger *slog.Logger) (Collector, error) {
        descs := make(map[string]*prometheus.Desc)
        for _, processName := range rke2ProcessFileMapping {
                descs[processName] = prometheus.NewDesc(
                        prometheus.BuildFQName(namespace, rke2ProcessSubsystem, "running"),
                        "Shows whether a specific RKE2 process is running (1 = running, 0 = not running, 2 = manifest file not present)",
                        []string{"process_name"}, nil,
                )
        }
        return &RKE2ProcessCollector{
                logger: logger,
                descs:  descs,
        }, nil
}

func (c *RKE2ProcessCollector) Update(ch chan<- prometheus.Metric) error {
        processStatus := make(map[string]float64)

        // Step 1: Set status based on manifest file presence
        for filePath, processName := range rke2ProcessFileMapping {
                if rke2_fileExists(filePath) {
                        processStatus[processName] = 0 // Assume not running initially
                } else {
                        processStatus[processName] = 2 // File not present
                }
        }

        // Step 2: Check /proc for running processes
        procEntries, err := os.ReadDir("/proc")
        if err != nil {
                return fmt.Errorf("failed to read /proc: %w", err)
        }

        for _, entry := range procEntries {
                if !entry.IsDir() {
                        continue
                }
                pid := entry.Name()
                if _, err := strconv.Atoi(pid); err != nil {
                        continue
                }
                procName, err := rke2_readProcessName(filepath.Join("/proc", pid))
                if err != nil {
                        continue
                }
                for _, expectedName := range rke2ProcessFileMapping {
                        if strings.HasPrefix(procName, expectedName) && processStatus[expectedName] != 2 {
                                processStatus[expectedName] = 1 // Running
                        }
                }
        }

        // Step 3: Export Prometheus metrics
        for processName, status := range processStatus {
                ch <- prometheus.MustNewConstMetric(
                        c.descs[processName],
                        prometheus.GaugeValue,
                        status,
                        processName,
                )
        }

        return nil
}

func rke2_fileExists(path string) bool {
        _, err := os.Stat(path)
        return err == nil
}

func rke2_readProcessName(pidPath string) (string, error) {
        cmdlinePath := filepath.Join(pidPath, "cmdline")
        content, err := os.ReadFile(cmdlinePath)
        if err == nil && len(content) > 0 {
                args := strings.Split(string(content), "\x00")
                if len(args) > 0 {
                        base := filepath.Base(args[0])
                        return strings.TrimSpace(base), nil
                }
        }

        // fallback to comm if cmdline fails
        commPath := filepath.Join(pidPath, "comm")
        file, err := os.Open(commPath)
        if err != nil {
                return "", err
        }
        defer file.Close()

        scanner := bufio.NewScanner(file)
        if scanner.Scan() {
                return strings.TrimSpace(scanner.Text()), nil
        }

        return "", fmt.Errorf("unable to read process name from %s", commPath)
}

func min(a, b int) int {
        if a < b {
                return a
        }
        return b
}

