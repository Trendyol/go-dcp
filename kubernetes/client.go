package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"time"

	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	metaV1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clientSet "k8s.io/client-go/kubernetes"
	v1 "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
)

const (
	DefaultNamespace        = "default"
	defaultK8sCallTimeout   = 10 * time.Second
	defaultK8sClientTimeout = 15 * time.Second
)

type Client interface {
	CoordinationV1() v1.CoordinationV1Interface
	AddLabel(key string, value string)
	RemoveLabel(key string)
	GetIdentity() *models.Identity
}

type client struct {
	myIdentity       *models.Identity
	clientSet        clientSet.Interface
	namespace        string
	podRetryInterval time.Duration
}

func (le *client) CoordinationV1() v1.CoordinationV1Interface {
	return le.clientSet.CoordinationV1()
}

func buildLabelPatch(key string, value any) ([]byte, error) {
	patch := map[string]any{
		"metadata": map[string]any{
			"labels": map[string]any{
				key: value,
			},
		},
	}
	return json.Marshal(patch)
}

type contextLabelClient interface {
	AddLabelWithContext(ctx context.Context, key string, value string)
	RemoveLabelWithContext(ctx context.Context, key string)
}

func (le *client) AddLabel(key string, value string) {
	le.AddLabelWithContext(context.Background(), key, value)
}

func (le *client) AddLabelWithContext(baseCtx context.Context, key string, value string) {
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	if baseCtx.Err() != nil {
		return
	}
	payload, err := buildLabelPatch(key, value)
	if err != nil {
		logger.Log.Error("failed to marshal add label patch", "error", err)
		return
	}

	ctx, cancel := context.WithTimeout(baseCtx, defaultK8sCallTimeout)
	defer cancel()

	_, err = le.clientSet.CoreV1().Pods(le.namespace).Patch(
		ctx,
		le.myIdentity.Name,
		types.MergePatchType,
		payload,
		metaV1.PatchOptions{},
	)
	if err != nil && baseCtx.Err() == nil {
		logger.Log.Error("failed to add label", "error", err)
	}
}

func (le *client) RemoveLabel(key string) {
	le.RemoveLabelWithContext(context.Background(), key)
}

func (le *client) RemoveLabelWithContext(baseCtx context.Context, key string) {
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	if baseCtx.Err() != nil {
		return
	}
	payload, err := buildLabelPatch(key, nil)
	if err != nil {
		logger.Log.Error("failed to marshal remove label patch", "error", err)
		return
	}

	ctx, cancel := context.WithTimeout(baseCtx, defaultK8sCallTimeout)
	defer cancel()

	_, err = le.clientSet.CoreV1().Pods(le.namespace).Patch(
		ctx,
		le.myIdentity.Name,
		types.MergePatchType,
		payload,
		metaV1.PatchOptions{},
	)
	if err != nil && baseCtx.Err() == nil {
		logger.Log.Error("failed to remove label", "error", err)
	}
}

func getNamespace() string {
	// https://github.com/kubernetes/client-go/blob/master/tools/clientcmd/client_config.go#L582C1-L597C2
	if ns := os.Getenv("POD_NAMESPACE"); ns != "" {
		return ns
	}

	if data, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace"); err == nil {
		if ns := strings.TrimSpace(string(data)); len(ns) > 0 {
			return ns
		}
	}

	return DefaultNamespace
}

func getPodName() (string, error) {
	if podName := os.Getenv("POD_NAME"); podName != "" {
		return podName, nil
	}
	return os.Hostname()
}

func (le *client) setIdentity() {
	podName, err := getPodName()
	if err != nil {
		logger.Log.Error("error while getting pod name", "error", err)
		panic(err)
	}

	var podIP string

	if podIPFromEnv := os.Getenv("POD_IP"); podIPFromEnv != "" {
		podIP = podIPFromEnv
	} else {
		var tries int
		var lastErr error

		for {
			ctx, cancel := context.WithTimeout(context.Background(), defaultK8sCallTimeout)
			pod, getErr := le.clientSet.CoreV1().Pods(le.namespace).Get(
				ctx,
				podName,
				metaV1.GetOptions{},
			)
			cancel()

			if getErr == nil && pod != nil && pod.Status.PodIP != "" {
				podIP = pod.Status.PodIP
				break
			}
			if getErr != nil {
				lastErr = getErr
				logger.Log.Warn("error while getting pod, retrying...", "error", getErr, "attempt", tries+1)
			} else {
				lastErr = nil
				logger.Log.Debug("pod ip is empty, waiting...")
			}

			tries++

			if tries >= 10 {
				if lastErr == nil {
					lastErr = errors.New("after 10 tries, pod ip is still empty")
				}
				logger.Log.Error("error while get pod ip", "error", lastErr)
				panic(lastErr)
			}

			retryInterval := le.podRetryInterval
			if retryInterval == 0 {
				retryInterval = time.Second
			}
			time.Sleep(retryInterval)
		}
	}

	le.myIdentity = &models.Identity{
		IP:              podIP,
		Name:            podName,
		ClusterJoinTime: time.Now().UnixNano(),
	}
}

func (le *client) GetIdentity() *models.Identity {
	return le.myIdentity
}

func NewClient() Client {
	kubernetesConfig, err := rest.InClusterConfig()
	if err != nil {
		logger.Log.Error("error while get kubernetes config", "error", err)
		panic(err)
	}
	kubernetesConfig.Timeout = defaultK8sClientTimeout

	namespace := getNamespace()

	logger.Log.Debug("kubernetes namespace", "namespace", namespace)

	c := &client{
		clientSet: clientSet.NewForConfigOrDie(kubernetesConfig),
		namespace: namespace,
	}

	c.setIdentity()

	return c
}
