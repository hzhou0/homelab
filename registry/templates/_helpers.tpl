{{ define "registry.fullname" -}}
{{ .Release.Name | trunc 63 | trimSuffix "-" }}
{{- end }}

{{ define "registry.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{ include "registry.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: homelab-registry
{{- end }}

{{ define "registry.selectorLabels" -}}
app.kubernetes.io/name: zot
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{ define "registry.port" }}5000{{ end }}
