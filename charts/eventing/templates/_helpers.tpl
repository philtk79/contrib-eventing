{{/* Names are prefixed with the release, so they stay apart from the platform's own in a shared namespace. */}}
{{- define "eventing.name" -}}
{{ .ctx.Release.Name }}-{{ .component }}
{{- end }}

{{- define "eventing.selectorLabels" -}}
app.kubernetes.io/name: eventing
app.kubernetes.io/instance: {{ .ctx.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end }}

{{- define "eventing.labels" -}}
{{ include "eventing.selectorLabels" . }}
app.kubernetes.io/version: {{ .ctx.Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .ctx.Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .ctx.Chart.Name .ctx.Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "eventing.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end }}

{{/* The ingress' own kcp kubeconfig, which the subscription controller writes. */}}
{{- define "eventing.ingressKCPSecret" -}}
{{ include "eventing.name" (dict "ctx" . "component" "ingress") }}-kcp
{{- end }}

{{/* The guard's own kcp kubeconfig, which the subscription controller writes. */}}
{{- define "eventing.guardKCPSecret" -}}
{{ include "eventing.name" (dict "ctx" . "component" "guard") }}-kcp
{{- end }}

{{- define "eventing.guardURL" -}}
http://{{ include "eventing.name" (dict "ctx" . "component" "guard") }}.{{ .Release.Namespace }}.svc.cluster.local
{{- end }}

{{/* The keys the ingress signs events with and the guard checks them with. */}}
{{- define "eventing.signingSecret" -}}
{{ include "eventing.name" (dict "ctx" . "component" "signing") }}
{{- end }}

{{- define "eventing.ingressURL" -}}
http://{{ include "eventing.name" (dict "ctx" . "component" "ingress") }}.{{ .Release.Namespace }}.svc.cluster.local
{{- end }}

{{- define "eventing.containerSecurityContext" -}}
allowPrivilegeEscalation: false
capabilities: {drop: [ALL]}
readOnlyRootFilesystem: true
runAsNonRoot: true
{{- end }}

{{- define "eventing.podSpec" -}}
securityContext:
  seccompProfile: {type: RuntimeDefault}
{{- with .Values.hostAliases }}
hostAliases:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end }}
