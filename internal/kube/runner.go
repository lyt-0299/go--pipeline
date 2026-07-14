package kube

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sort"
	"strings"
	"time"
	"unicode"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	appsv1client "k8s.io/client-go/kubernetes/typed/apps/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/retry"
)

var (
	ErrInvalidArgument   = errors.New("invalid kubernetes argument")
	ErrUnavailable       = errors.New("kubernetes integration is disabled")
	ErrDependency        = errors.New("kubernetes api request failed")
	ErrUnauthorized      = errors.New("kubernetes api authentication failed")
	ErrForbidden         = errors.New("kubernetes api access forbidden")
	ErrNotFound          = errors.New("kubernetes resource not found")
	ErrResourceExpired   = errors.New("kubernetes list snapshot expired")
	ErrConflict          = errors.New("kubernetes resource conflict")
	ErrRateLimited       = errors.New("kubernetes api rate limited")
	ErrTimeout           = errors.New("kubernetes api timeout")
	ErrContainerNotFound = errors.New("deployment container not found")
)

type APIError struct {
	Kind  error
	Op    string
	Cause error
}

func (e *APIError) Error() string {
	if e.Cause == nil {
		return e.Op
	}
	return fmt.Sprintf("%s: %v", e.Op, e.Cause)
}

func (e *APIError) Unwrap() error        { return e.Cause }
func (e *APIError) Is(target error) bool { return target == e.Kind }

type ContainerImage struct {
	Name  string `json:"name"`
	Image string `json:"image"`
}

type DeploymentSummary struct {
	Namespace           string           `json:"namespace"`
	Name                string           `json:"name"`
	UID                 string           `json:"uid"`
	DesiredReplicas     int32            `json:"desired_replicas"`
	ReadyReplicas       int32            `json:"ready_replicas"`
	UpdatedReplicas     int32            `json:"updated_replicas"`
	AvailableReplicas   int32            `json:"available_replicas"`
	UnavailableReplicas int32            `json:"unavailable_replicas"`
	Containers          []ContainerImage `json:"containers"`
	Generation          int64            `json:"generation"`
	ObservedGeneration  int64            `json:"observed_generation"`
	ResourceVersion     string           `json:"resource_version"`
}

type DeploymentPage struct {
	Items           []DeploymentSummary `json:"items"`
	Continue        string              `json:"continue"`
	ResourceVersion string              `json:"resource_version"`
}

type ListDeploymentsInput struct {
	Namespace     string
	LabelSelector string
	Limit         int64
	Continue      string
}

type UpdateDeploymentImageInput struct {
	Namespace string `json:"-"`
	Name      string `json:"-"`
	Container string `json:"container"`
	Image     string `json:"image"`
}

type WaitRolloutInput struct {
	Namespace  string
	Name       string
	Generation int64
}

type DeploymentImageResult struct {
	Namespace       string `json:"namespace"`
	Name            string `json:"name"`
	UID             string `json:"uid"`
	Container       string `json:"container"`
	PreviousImage   string `json:"previous_image"`
	Image           string `json:"image"`
	Changed         bool   `json:"changed"`
	Generation      int64  `json:"generation"`
	ResourceVersion string `json:"resource_version"`
}

type Runner struct {
	adapter      DeploymentAdapter
	timeout      time.Duration
	pollInterval time.Duration
	environment  string
}

func New(mode, kubeconfigPath, environment string) (*Runner, error) {
	mode = strings.ToLower(strings.TrimSpace(mode))
	environment = strings.ToLower(strings.TrimSpace(environment))
	if environment == "" {
		environment = "test"
	}
	if problems := validation.IsDNS1123Label(environment); len(problems) > 0 {
		return nil, fmt.Errorf("%w: invalid kubernetes environment", ErrInvalidArgument)
	}
	if mode == "" || mode == "disabled" {
		return &Runner{
			timeout: 5 * time.Second, pollInterval: 500 * time.Millisecond,
			environment: environment,
		}, nil
	}

	var cfg *rest.Config
	var err error
	switch mode {
	case "kubeconfig":
		if strings.TrimSpace(kubeconfigPath) == "" {
			return nil, fmt.Errorf("%w: kubeconfig path is required", ErrInvalidArgument)
		}
		cfg, err = clientcmd.BuildConfigFromFlags("", strings.TrimSpace(kubeconfigPath))
	case "incluster":
		cfg, err = rest.InClusterConfig()
	default:
		return nil, fmt.Errorf("%w: unsupported mode %q", ErrInvalidArgument, mode)
	}
	if err != nil {
		return nil, fmt.Errorf("build kubernetes config: %w", err)
	}
	cfg.Timeout = 5 * time.Second
	cfg.QPS = 20
	cfg.Burst = 40
	cfg.UserAgent = "go-pipeline/stage14"

	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("create kubernetes client: %w", err)
	}
	return NewWithApps(clientset.AppsV1(), environment), nil
}

func NewWithApps(apps appsv1client.AppsV1Interface, environment string) *Runner {
	environment = strings.ToLower(strings.TrimSpace(environment))
	if environment == "" {
		environment = "test"
	}
	return &Runner{
		adapter:      NewClientGoAdapter(apps),
		timeout:      5 * time.Second,
		pollInterval: 500 * time.Millisecond,
		environment:  environment,
	}
}

func (r *Runner) Enabled() bool { return r != nil && r.adapter != nil }

func (r *Runner) Environment() string {
	if r == nil {
		return ""
	}
	return r.environment
}

func (r *Runner) ListDeployments(ctx context.Context, input ListDeploymentsInput) (DeploymentPage, error) {
	input.Namespace = strings.TrimSpace(input.Namespace)
	input.LabelSelector = strings.TrimSpace(input.LabelSelector)
	if err := validateListInput(input); err != nil {
		return DeploymentPage{}, err
	}
	if !r.Enabled() {
		return DeploymentPage{}, ErrUnavailable
	}
	if input.Limit == 0 {
		input.Limit = 100
	}

	requestCtx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	list, err := r.adapter.ListDeployments(requestCtx, input.Namespace, metav1.ListOptions{
		LabelSelector: input.LabelSelector,
		Limit:         input.Limit,
		Continue:      input.Continue,
	})
	if err != nil {
		return DeploymentPage{}, classifyAPIError(requestCtx, "list deployments", err)
	}

	items := make([]DeploymentSummary, 0, len(list.Items))
	for i := range list.Items {
		items = append(items, summarizeDeployment(&list.Items[i]))
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].Namespace == items[j].Namespace {
			return items[i].Name < items[j].Name
		}
		return items[i].Namespace < items[j].Namespace
	})
	return DeploymentPage{
		Items: items, Continue: list.Continue, ResourceVersion: list.ResourceVersion,
	}, nil
}

func (r *Runner) UpdateDeploymentImage(
	ctx context.Context,
	input UpdateDeploymentImageInput,
) (DeploymentImageResult, error) {
	input.Namespace = strings.TrimSpace(input.Namespace)
	input.Name = strings.TrimSpace(input.Name)
	input.Container = strings.TrimSpace(input.Container)
	if err := validateUpdateInput(input); err != nil {
		return DeploymentImageResult{}, err
	}
	if !r.Enabled() {
		return DeploymentImageResult{}, ErrUnavailable
	}

	requestCtx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	var result DeploymentImageResult
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		current, err := r.adapter.GetDeployment(requestCtx, input.Namespace, input.Name)
		if err != nil {
			return err
		}

		candidate := current.DeepCopy()
		for i := range candidate.Spec.Template.Spec.Containers {
			container := &candidate.Spec.Template.Spec.Containers[i]
			if container.Name != input.Container {
				continue
			}
			if container.Image == input.Image {
				result = imageResult(current, input, container.Image, false)
				return nil
			}

			previous := container.Image
			container.Image = input.Image
			updated, updateErr := r.adapter.UpdateDeployment(requestCtx, input.Namespace, candidate)
			if updateErr == nil {
				result = imageResult(updated, input, previous, true)
			}
			return updateErr
		}
		return ErrContainerNotFound
	})
	if err != nil {
		if errors.Is(err, ErrContainerNotFound) {
			return DeploymentImageResult{}, err
		}
		return DeploymentImageResult{}, classifyAPIError(requestCtx, "update deployment image", err)
	}
	return result, nil
}

func (r *Runner) WaitDeploymentRollout(
	ctx context.Context,
	input WaitRolloutInput,
) (DeploymentSummary, error) {
	input.Namespace = strings.TrimSpace(input.Namespace)
	input.Name = strings.TrimSpace(input.Name)
	if problems := validation.IsDNS1123Label(input.Namespace); len(problems) > 0 {
		return DeploymentSummary{}, fmt.Errorf("%w: invalid namespace", ErrInvalidArgument)
	}
	if problems := validation.IsDNS1123Subdomain(input.Name); len(problems) > 0 || input.Generation < 0 {
		return DeploymentSummary{}, fmt.Errorf("%w: invalid deployment rollout target", ErrInvalidArgument)
	}
	if !r.Enabled() {
		return DeploymentSummary{}, ErrUnavailable
	}

	interval := r.pollInterval
	if interval <= 0 {
		interval = 500 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		requestCtx, cancel := context.WithTimeout(ctx, r.timeout)
		current, err := r.adapter.GetDeployment(requestCtx, input.Namespace, input.Name)
		if err != nil {
			classified := classifyAPIError(requestCtx, "wait deployment rollout", err)
			cancel()
			return DeploymentSummary{}, classified
		}
		cancel()
		if rolloutComplete(current, input.Generation) {
			return summarizeDeployment(current), nil
		}

		select {
		case <-ctx.Done():
			return DeploymentSummary{}, classifyAPIError(ctx, "wait deployment rollout", ctx.Err())
		case <-ticker.C:
		}
	}
}

func rolloutComplete(deployment *appsv1.Deployment, targetGeneration int64) bool {
	desired := int32(1)
	if deployment.Spec.Replicas != nil {
		desired = *deployment.Spec.Replicas
	}
	status := deployment.Status
	return status.ObservedGeneration >= targetGeneration &&
		status.UpdatedReplicas == desired &&
		status.AvailableReplicas == desired &&
		status.UnavailableReplicas == 0
}

func validateListInput(input ListDeploymentsInput) error {
	if problems := validation.IsDNS1123Label(input.Namespace); len(problems) > 0 {
		return fmt.Errorf("%w: invalid namespace", ErrInvalidArgument)
	}
	if len(input.LabelSelector) > 256 {
		return fmt.Errorf("%w: label selector is too long", ErrInvalidArgument)
	}
	if input.LabelSelector != "" {
		if _, err := labels.Parse(input.LabelSelector); err != nil {
			return fmt.Errorf("%w: invalid label selector", ErrInvalidArgument)
		}
	}
	if input.Limit < 0 || input.Limit > 200 {
		return fmt.Errorf("%w: limit must be between 1 and 200", ErrInvalidArgument)
	}
	if len(input.Continue) > 2048 {
		return fmt.Errorf("%w: continue token is too long", ErrInvalidArgument)
	}
	return nil
}

func validateUpdateInput(input UpdateDeploymentImageInput) error {
	if problems := validation.IsDNS1123Label(input.Namespace); len(problems) > 0 {
		return fmt.Errorf("%w: invalid namespace", ErrInvalidArgument)
	}
	if problems := validation.IsDNS1123Subdomain(input.Name); len(problems) > 0 {
		return fmt.Errorf("%w: invalid deployment name", ErrInvalidArgument)
	}
	if problems := validation.IsDNS1123Label(input.Container); len(problems) > 0 {
		return fmt.Errorf("%w: invalid container name", ErrInvalidArgument)
	}
	if input.Image == "" || len(input.Image) > 512 || strings.IndexFunc(input.Image, unicode.IsSpace) >= 0 {
		return fmt.Errorf("%w: invalid container image", ErrInvalidArgument)
	}
	return nil
}

func summarizeDeployment(deployment *appsv1.Deployment) DeploymentSummary {
	containers := make([]ContainerImage, 0, len(deployment.Spec.Template.Spec.Containers))
	for _, container := range deployment.Spec.Template.Spec.Containers {
		containers = append(containers, ContainerImage{Name: container.Name, Image: container.Image})
	}
	sort.Slice(containers, func(i, j int) bool { return containers[i].Name < containers[j].Name })
	desired := int32(1)
	if deployment.Spec.Replicas != nil {
		desired = *deployment.Spec.Replicas
	}
	return DeploymentSummary{
		Namespace: deployment.Namespace, Name: deployment.Name, UID: string(deployment.UID),
		DesiredReplicas: desired, ReadyReplicas: deployment.Status.ReadyReplicas,
		UpdatedReplicas:     deployment.Status.UpdatedReplicas,
		AvailableReplicas:   deployment.Status.AvailableReplicas,
		UnavailableReplicas: deployment.Status.UnavailableReplicas,
		Containers:          containers, Generation: deployment.Generation,
		ObservedGeneration: deployment.Status.ObservedGeneration,
		ResourceVersion:    deployment.ResourceVersion,
	}
}

func imageResult(
	deployment *appsv1.Deployment,
	input UpdateDeploymentImageInput,
	previous string,
	changed bool,
) DeploymentImageResult {
	return DeploymentImageResult{
		Namespace: deployment.Namespace, Name: deployment.Name, UID: string(deployment.UID),
		Container: input.Container, PreviousImage: previous, Image: input.Image, Changed: changed,
		Generation: deployment.Generation, ResourceVersion: deployment.ResourceVersion,
	}
}

func classifyAPIError(ctx context.Context, op string, err error) error {
	if err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		if errors.Is(ctxErr, context.DeadlineExceeded) {
			return &APIError{Kind: ErrTimeout, Op: op, Cause: ctxErr}
		}
		return ctxErr
	}

	kind := ErrDependency
	switch {
	case apierrors.IsUnauthorized(err):
		kind = ErrUnauthorized
	case apierrors.IsForbidden(err):
		kind = ErrForbidden
	case apierrors.IsNotFound(err):
		kind = ErrNotFound
	case apierrors.IsResourceExpired(err) || (strings.HasPrefix(op, "list ") && apierrors.IsGone(err)):
		kind = ErrResourceExpired
	case apierrors.IsConflict(err):
		kind = ErrConflict
	case apierrors.IsTooManyRequests(err):
		kind = ErrRateLimited
	case apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err):
		kind = ErrTimeout
	case apierrors.IsInvalid(err) || apierrors.IsBadRequest(err):
		kind = ErrInvalidArgument
	default:
		var networkError net.Error
		if errors.As(err, &networkError) && networkError.Timeout() {
			kind = ErrTimeout
		}
	}
	return &APIError{Kind: kind, Op: op, Cause: err}
}
