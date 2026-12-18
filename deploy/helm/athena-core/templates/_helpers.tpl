{{- define "athena.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "athena.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name (include "athena.name" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "athena.labels" -}}
app.kubernetes.io/name: {{ include "athena.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: athena
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
dev.athena/edition: {{ .Values.edition | quote }}
dev.athena/source-sha: {{ .Values.sourceSha | quote }}
{{- end -}}

{{- define "athena.image" -}}
{{- required "image.reference must be an immutable repository digest" .Values.image.reference -}}
{{- end -}}

{{- define "athena.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "athena.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- required "serviceAccount.name is required when serviceAccount.create is false" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "athena.operationServiceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
default
{{- else -}}
{{- required "serviceAccount.name is required when serviceAccount.create is false" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/* Chart values own non-secret settings and database identity. OIDC may
contain confidential client credentials and belongs to the runtime Secret. */}}
{{- define "athena.runtimeEnv" -}}
{{- if hasKey .Values.config "ATHENA_AUTH_OIDC_PROVIDERS_JSON" -}}
{{- fail "ATHENA_AUTH_OIDC_PROVIDERS_JSON belongs in the runtime Secret, not config" -}}
{{- end -}}
- name: ATHENA_KUBERNETES_MATERIALIZER_IMAGE
  value: {{ .Values.platformImages.kubernetesMaterializer | quote }}
{{- range $key, $value := omit .Values.config "ATHENA_KUBERNETES_MATERIALIZER_IMAGE" "POSTGRES_HOST" "POSTGRES_PORT" "POSTGRES_USER" "POSTGRES_DB" }}
- name: {{ $key }}
  value: {{ $value | quote }}
{{- end }}
- name: POSTGRES_HOST
  value: {{ .Values.database.host | quote }}
- name: POSTGRES_PORT
  value: {{ .Values.database.port | quote }}
- name: POSTGRES_USER
  value: {{ .Values.database.user | quote }}
- name: POSTGRES_DB
  value: {{ .Values.database.database | quote }}
{{- end -}}

{{- define "athena.runtimeEnvFrom" -}}
- secretRef:
    name: {{ required "secretName is required" .Values.secretName }}
{{- end -}}
