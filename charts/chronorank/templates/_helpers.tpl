{{/* Helm also allows dotted releases and leading digits. Services require DNS-1035 names. */}}
{{- define "chronorank.release" -}}
{{- if regexMatch "^[a-z][a-z0-9-]*$" .Release.Name -}}
{{ .Release.Name }}
{{- else -}}
{{ printf "cr-%s-%s" (.Release.Name | replace "." "-" | trunc 38 | trimSuffix "-") (sha256sum .Release.Name | trunc 12) }}
{{- end -}}
{{- end -}}

{{/* Preserve a suffix hash for long Kubernetes names, leaving room for a pod ordinal. */}}
{{- define "chronorank.podBase" -}}
{{- if gt (len .) 52 -}}
{{ printf "%s-%s" (trunc 39 . | trimSuffix "-") (sha256sum . | trunc 12) }}
{{- else -}}
{{ . }}
{{- end -}}
{{- end -}}

{{- define "chronorank.image" -}}
{{ printf "%s:%s" .Values.image.repository .Values.image.tag | quote }}
{{- end -}}

{{- define "chronorank.appLabels" -}}
app.kubernetes.io/name: chronorank
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end -}}

{{/* Each entry identifies one immutable manifest; the order also controls staging. */}}
{{- define "chronorank.manifest" -}}
{{ dict "scope" .scope.name "epoch" (int64 .epoch.epoch) "topic" .scope.topic "owners" .epoch.partitionOwners | toJson }}
{{- end -}}

{{- define "chronorank.secretEnv" -}}
- name: {{ .key }}
  valueFrom:
    secretKeyRef:
      name: {{ .root.Values.credentials.accessSecret | quote }}
      key: {{ .key }}
{{- end -}}

{{- define "chronorank.caEnv" -}}
- name: SSL_CERT_FILE
  value: /trust/ca.crt
{{- end -}}

{{- define "chronorank.caMount" -}}
- name: trust
  mountPath: /trust
  readOnly: true
{{- end -}}

{{- define "chronorank.caVolume" -}}
- name: trust
  configMap:
    name: {{ .Values.tls.caConfigMap | quote }}
    items:
      - key: ca.crt
        path: ca.crt
{{- end -}}

{{- define "chronorank.validate" -}}
{{- $names := dict -}}
{{- $topics := dict -}}
{{- $sets := dict -}}
{{- range $scope := .Values.scopes -}}
  {{- if hasKey $names $scope.name }}{{ fail (printf "duplicate scope %q" $scope.name) }}{{ end -}}
  {{- if hasKey $topics $scope.topic }}{{ fail (printf "duplicate scope topic %q" $scope.topic) }}{{ end -}}
  {{- $_ := set $names $scope.name true -}}
  {{- $_ = set $topics $scope.topic true -}}
  {{- $epochs := list $scope -}}
  {{- with $scope.stagedEpoch -}}
    {{- if le (int64 .epoch) (int64 $scope.epoch) }}{{ fail (printf "%s: stagedEpoch.epoch must be higher than epoch" $scope.name) }}{{ end -}}
    {{- if ne (len .partitionOwners) (len $scope.partitionOwners) }}{{ fail (printf "%s: staged epoch must preserve the partition count" $scope.name) }}{{ end -}}
    {{- $epochs = append $epochs . -}}
  {{- end -}}
  {{- range $epoch := $epochs -}}
    {{- range $owner := uniq $epoch.partitionOwners -}}
      {{- $name := include "chronorank.podBase" (printf "%s-%s-e%d-%s" (include "chronorank.release" $) $scope.name (int64 $epoch.epoch) $owner) -}}
      {{- if hasKey $sets $name }}{{ fail (printf "scope and shard names produce a duplicate StatefulSet name %q" $name) }}{{ end -}}
      {{- $_ = set $sets $name true -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{- define "chronorank.podSecurity" -}}
securityContext:
  runAsNonRoot: true
  seccompProfile: {type: RuntimeDefault}
{{- end -}}

{{- define "chronorank.containerSecurity" -}}
securityContext:
  allowPrivilegeEscalation: false
  capabilities: {drop: ["ALL"]}
{{- end -}}
