{{ define "hedgehog.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{ include "hedgehog.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: homelab-hedgehog
{{- end }}

{{ define "hedgehog.selectorLabels" -}}
app.kubernetes.io/name: hedgehog
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{ define "hedgehog.fullname" -}}
{{ .Release.Name | trunc 63 | trimSuffix "-" }}
{{- end }}

{{ define "hedgehog.serviceName" }}{{ include "hedgehog.fullname" . | trunc 55 | trimSuffix "-" }}-webhook{{ end }}
{{ define "hedgehog.tlsSecretName" }}{{ include "hedgehog.serviceName" . }}-tls{{ end }}

{{- /* The rootless image's own user, which rootlesskit maps as root in its user namespace. */ -}}
{{ define "hedgehog.buildkitID" }}1000{{ end }}
