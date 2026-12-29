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
	processSubsystem = "k8s_process"
)

var (
	processFileMapping = map[string]string{
		"/etc/kubernetes/ssl/kubecfg-kube-controller-manager.yaml": "kube-controller",
		"/etc/kubernetes/ssl/kubecfg-kube-scheduler.yaml":          "kube-scheduler",
		"/etc/kubernetes/ssl/kubecfg-kube-apiserver-*.yaml":        "kube-apiserver",
		"/etc/kubernetes/ssl/kubecfg-kube-node.yaml":               "kubelet",
		"/etc/kubernetes/ssl/kubecfg-kube-proxy.yaml":              "kube-proxy",
		"/etc/kubernetes/ssl/kube-etcd-*.pem":                      "etcd",
	}
)

// KubernetesProcessCollector collects metrics about Kubernetes-related processes.
type KubernetesProcessCollector struct {
	logger *slog.Logger
	descs  map[string]*prometheus.Desc
}

func init() {
	registerCollector("kubernetes_process", defaultDisabled, NewKubernetesProcessCollector)
}

// NewKubernetesProcessCollector returns a new Collector exposing Kubernetes-related process stats.
func NewKubernetesProcessCollector(logger *slog.Logger) (Collector, error) {
	descs := make(map[string]*prometheus.Desc)
	for _, processName := range processFileMapping {
		descs[processName] = prometheus.NewDesc(
			prometheus.BuildFQName(namespace, processSubsystem, "running"),
			"Shows whether a specific Kubernetes process is running (1 if running, 0 if not, 2 if file is not present)",
			[]string{"process_name"}, nil,
		)
	}
	return &KubernetesProcessCollector{
		logger: logger,
		descs:  descs,
	}, nil
}

// Update implements the Collector interface and updates the Prometheus metrics.
func (c *KubernetesProcessCollector) Update(ch chan<- prometheus.Metric) error {
	processStatus := make(map[string]float64)

	for configFile, processName := range processFileMapping {
		if strings.Contains(configFile, "*") {
			matchingFiles, err := filepath.Glob(configFile)
			if err != nil {
				return fmt.Errorf("error globbing file pattern: %w", err)
			}
			if len(matchingFiles) > 0 {
				processStatus[processName] = 1
			} else {
				processStatus[processName] = 2
			}
			continue
		}

		if fileExists(configFile) {
			processStatus[processName] = 0
		} else {
			processStatus[processName] = 2
		}
	}

	procEntries, err := os.ReadDir("/proc")
	if err != nil {
		return fmt.Errorf("error reading /proc directory: %w", err)
	}

	for _, entry := range procEntries {
		if entry.IsDir() {
			pid := entry.Name()
			if _, err := strconv.Atoi(pid); err == nil {
				commPath := filepath.Join("/proc", pid, "comm")
				processName, err := readProcessName(commPath)
				if err == nil {
					if _, exists := processStatus[processName]; exists && processStatus[processName] != 2 {
						processStatus[processName] = 1
					}
				}
			}
		}
	}

	for processName, status := range processStatus {
		if status != 0 && status != 1 && status != 2 {
			status = -1
		}
		ch <- prometheus.MustNewConstMetric(c.descs[processName], prometheus.GaugeValue, status, processName)
	}

	return nil
}

func fileExists(filePath string) bool {
	if _, err := os.Stat(filePath); os.IsNotExist(err) {
		return false
	}
	return true
}

func readProcessName(filePath string) (string, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return "", err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	if scanner.Scan() {
		return strings.TrimSpace(scanner.Text()), nil
	}

	return "", fmt.Errorf("unable to read process name")
}

