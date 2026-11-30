{{- define "convex.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "convex.fullname" -}}
{{- default .Release.Name .Values.fullnameOverride | trunc 54 | trimSuffix "-" -}}
{{- end -}}

{{- define "convex.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "convex.selectorLabels" -}}
app.kubernetes.io/name: {{ include "convex.name" . | quote }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end -}}

{{- define "convex.componentLabels" -}}
helm.sh/chart: {{ include "convex.chart" .ctx }}
{{ include "convex.selectorLabels" .ctx }}
app.kubernetes.io/managed-by: {{ .ctx.Release.Service }}
app.kubernetes.io/part-of: convex
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "convex.componentSelectorLabels" -}}
{{ include "convex.selectorLabels" .ctx }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "convex.usherName" -}}{{ include "convex.fullname" . }}-usher{{- end -}}
{{- define "convex.bigbrainName" -}}{{ include "convex.fullname" . }}-bigbrain{{- end -}}

{{- define "convex.deploymentName" -}}
{{- $name := required "deployments[].name is required" .name -}}
{{- if not (kindIs "string" $name) -}}
{{- fail (printf "deployments[].name must be a string, not a YAML %s: quote it or use --set-string" (kindOf $name)) -}}
{{- end -}}
{{- $name -}}
{{- end -}}

{{- define "convex.bigbrainDeployments" -}}
{{- $pairs := list -}}
{{- range .Values.deployments -}}
{{- $name := include "convex.deploymentName" . -}}
{{- $namespace := required "deployments[].namespace is required" .namespace -}}
{{- $pairs = append $pairs (printf "%s=%s" $name $namespace) -}}
{{- end -}}
{{- join "," $pairs -}}
{{- end -}}

{{- define "convex.imagePullSecrets" -}}
{{- with .Values.image.pullSecrets -}}
imagePullSecrets:
  {{- toYaml . | nindent 2 }}
{{- end -}}
{{- end -}}

{{- define "convex.listenPort" -}}
{{- splitList ":" . | last -}}
{{- end -}}

{{- define "convex.podScheduling" -}}
{{- $out := list -}}
{{- with .nodeSelector -}}
{{- $out = append $out (printf "nodeSelector:\n%s" (toYaml . | indent 2)) -}}
{{- end -}}
{{- with .tolerations -}}
{{- $out = append $out (printf "tolerations:\n%s" (toYaml . | indent 2)) -}}
{{- end -}}
{{- with .topologySpreadConstraints -}}
{{- $out = append $out (printf "topologySpreadConstraints:\n%s" (toYaml . | indent 2)) -}}
{{- end -}}
{{- join "\n" $out -}}
{{- end -}}

{{- define "convex.nodeAffinity" -}}
{{- if or .preferredNode .nodes -}}
nodeAffinity:
  {{- with .preferredNode }}
  preferredDuringSchedulingIgnoredDuringExecution:
    - weight: 1
      preference:
        matchExpressions:
          - key: kubernetes.io/hostname
            operator: In
            values:
              - {{ . | quote }}
  {{- end }}
  {{- with .nodes }}
  requiredDuringSchedulingIgnoredDuringExecution:
    nodeSelectorTerms:
      - matchExpressions:
          - key: kubernetes.io/hostname
            operator: In
            values:
              {{- range . }}
              - {{ . | quote }}
              {{- end }}
  {{- end }}
{{- end }}
{{- end -}}

{{- define "convex.updateStrategy" -}}
{{- if not (has .type (list "RollingUpdate" "Recreate")) -}}
{{- fail (printf "updateStrategy.type=%q is invalid; use RollingUpdate or Recreate" .type) -}}
{{- end -}}
strategy:
  type: {{ .type }}
  {{- if and (eq .type "RollingUpdate") .rollingUpdate }}
  rollingUpdate:
    maxUnavailable: {{ .rollingUpdate.maxUnavailable }}
    maxSurge: {{ .rollingUpdate.maxSurge }}
  {{- end }}
{{- end -}}

{{- define "convex.image" -}}
{{- $tag := required (printf "%s.image.tag is required" .component) .spec.tag -}}
{{- if not (kindIs "string" $tag) -}}
{{- fail (printf "%s.image.tag must be a string, not a YAML %s: quote it or use --set-string" .component (kindOf $tag)) -}}
{{- end -}}
{{- $ref := .spec.repository -}}
{{- with .ctx.Values.image.registry -}}
{{- $ref = printf "%s/%s" . $ref -}}
{{- end -}}
{{- printf "%s:%s" $ref $tag -}}
{{- end -}}
