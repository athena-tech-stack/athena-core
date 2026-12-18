{{- define "athena-runner.fullname" -}}
{{- printf "%s-athena-runner" .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- define "athena-runner.labels" -}}
app.kubernetes.io/name: athena-runner
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}
