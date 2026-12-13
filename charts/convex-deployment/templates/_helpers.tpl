{{- define "convex.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "convex.fullname" -}}
{{- default .Release.Name .Values.fullnameOverride | trunc 53 | trimSuffix "-" -}}
{{- end -}}

{{- define "convex.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "convex.selectorLabels" -}}
app.kubernetes.io/name: {{ include "convex.name" . | quote }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end -}}

{{- define "convex.labels" -}}
helm.sh/chart: {{ include "convex.chart" . }}
{{ include "convex.selectorLabels" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: convex
{{- end -}}

{{- define "convex.componentLabels" -}}
{{ include "convex.labels" .ctx }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "convex.componentSelectorLabels" -}}
{{ include "convex.selectorLabels" .ctx }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "convex.leaderName" -}}{{ include "convex.fullname" . }}-leader{{- end -}}
{{- define "convex.followerName" -}}{{ include "convex.fullname" . }}-follower{{- end -}}
{{- define "convex.funrunName" -}}{{ include "convex.fullname" . }}-funrun{{- end -}}
{{- define "convex.dashboardName" -}}{{ include "convex.fullname" . }}-dashboard{{- end -}}
{{- define "convex.ckicName" -}}{{ include "convex.fullname" . }}-ckic{{- end -}}

{{- define "convex.ckicCors" -}}
{{- $regexp := printf "^(?:%s)$" (required "ingress.ckic.cors.<host>.originRegexp is required when cors is set for a host" .originRegexp) -}}
{{- if regexMatch "\\s" $regexp -}}
{{- fail "ingress.ckic.cors.<host>.originRegexp must not contain whitespace: it is rendered as one Caddy token" -}}
{{- end -}}
@cors_origin header_regexp Origin {{ $regexp }}
@cors_preflight {
  method OPTIONS
  header Access-Control-Request-Method *
  header_regexp Origin {{ $regexp }}
}
header @cors_origin {
  Access-Control-Allow-Origin "{http.request.header.Origin}"
{{- if .allowCredentials }}
  Access-Control-Allow-Credentials "true"
{{- end }}
{{- with .exposeHeaders }}
  Access-Control-Expose-Headers {{ . | quote }}
{{- end }}
  defer
}
header {
  +Vary "Origin"
  defer
}
header @cors_preflight {
  Access-Control-Allow-Origin "{http.request.header.Origin}"
  Access-Control-Allow-Methods {{ .allowMethods | default "{http.request.header.Access-Control-Request-Method}" | quote }}
  Access-Control-Allow-Headers {{ .allowHeaders | default "{http.request.header.Access-Control-Request-Headers}" | quote }}
{{- if .allowCredentials }}
  Access-Control-Allow-Credentials "true"
{{- end }}
  Access-Control-Max-Age {{ ternary (int64 .maxAge) 86400 (eq (include "convex.set" .maxAge) "1") | quote }}
  Vary "Origin, Access-Control-Request-Method, Access-Control-Request-Headers"
}
respond @cors_preflight 204
{{- end -}}

{{- define "convex.instanceSecretName" -}}
{{- default (printf "%s-instance" (include "convex.fullname" .)) .Values.instance.secretRef.name -}}
{{- end -}}

{{- define "convex.dbSecretName" -}}
{{- default (printf "%s-db" (include "convex.fullname" .)) .Values.db.passwordRef.name -}}
{{- end -}}

{{- define "convex.image" -}}
{{- $ctx := .ctx -}}
{{- $top := $ctx.Values.image -}}
{{- $spec := .spec -}}
{{- $registry := default $top.registry $spec.registry -}}
{{- $repo := default $top.repository $spec.repository -}}
{{- $tag := $spec.tag | default $top.tag | required "image.tag is required" -}}
{{- if not (kindIs "string" $tag) -}}
{{- fail (printf "image tag %v (%s) must be a string: quote it in YAML or use --set-string" $tag (kindOf $tag)) -}}
{{- end -}}
{{- $ref := $repo -}}
{{- if $registry -}}
{{- $ref = printf "%s/%s" $registry $repo -}}
{{- end -}}
{{- printf "%s:%s" $ref $tag -}}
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

{{- define "convex.set" -}}
{{- if not (or (kindIs "invalid" .) (eq (toString .) "")) -}}1{{- end -}}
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
{{- with .nodes -}}
nodeAffinity:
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
{{- end -}}

{{- define "convex.updateStrategy" -}}
{{- $s := . | default dict -}}
{{- $type := $s.type | default "RollingUpdate" -}}
{{- if not (has $type (list "RollingUpdate" "Recreate")) -}}
{{- fail (printf "updateStrategy.type=%q is invalid; use RollingUpdate or Recreate" $type) -}}
{{- end -}}
strategy:
  type: {{ $type }}
  {{- if eq $type "RollingUpdate" }}
  {{- $ru := $s.rollingUpdate | default dict }}
  rollingUpdate:
    maxUnavailable: {{ dig "maxUnavailable" 0 $ru }}
    maxSurge: {{ dig "maxSurge" 1 $ru }}
  {{- end }}
{{- end -}}

{{- define "convex.backendDiscoveryLabels" -}}
{{- $ctx := .ctx -}}
convex/component: backend
convex/instance: {{ required "instance.name is required" $ctx.Values.instance.name | quote }}
convex/role: {{ .role }}
{{- end -}}

{{- define "convex.storageMountPath" -}}
{{- default "/convex/data" .Values.storage.nfs.mountPath -}}
{{- end -}}

{{- define "convex.dataVolume" -}}
{{- $nfs := .Values.storage.nfs -}}
- name: data
  nfs:
    server: {{ required "storage.nfs.server is required" $nfs.server | quote }}
    path: {{ required "storage.nfs.path is required" $nfs.path | quote }}
{{- end -}}

{{- define "convex.dataVolumeMount" -}}
- name: data
  mountPath: {{ include "convex.storageMountPath" . | quote }}
{{- end -}}

{{- define "convex.pgEnv" -}}
{{- $db := .Values.db -}}
{{- if not (has $db.sslMode (list "disable" "require")) -}}
{{- fail (printf "db.sslMode must be disable or require, got %q" $db.sslMode) -}}
{{- end -}}
- name: DB_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ include "convex.dbSecretName" . | quote }}
      key: {{ default "db-password" $db.passwordRef.key | quote }}
- name: POSTGRES_URL
  value: "postgres://{{ $db.user }}:$(DB_PASSWORD)@{{ required "db.host is required" $db.host }}:{{ $db.port }}?options=-cidle_in_transaction_session_timeout%3D10s%09-ctcp_keepalives_idle%3D60%09-ctcp_keepalives_interval%3D10%09-ctcp_keepalives_count%3D3{{- if eq $db.sslMode "disable" }}&sslmode=disable{{- end }}"
{{- if eq $db.sslMode "disable" }}
- name: DO_NOT_REQUIRE_SSL
  value: "1"
{{- end }}
{{- end -}}

{{- define "convex.commonBackendEnv" -}}
- name: INSTANCE_NAME
  value: {{ required "instance.name is required" .Values.instance.name | quote }}
- name: INSTANCE_SECRET
  valueFrom:
    secretKeyRef:
      name: {{ include "convex.instanceSecretName" . | quote }}
      key: {{ default "instance-secret" .Values.instance.secretRef.key | quote }}
{{ include "convex.pgEnv" . }}
- name: CONVEX_CLOUD_ORIGIN
  value: "https://{{ required "hosts.api is required" .Values.hosts.api }}"
- name: CONVEX_SITE_ORIGIN
  value: "https://{{ required "hosts.site is required" .Values.hosts.site }}"
{{- $origins := .Values.backend.corsOrigins | default list }}
{{- with .Values.hosts.dashboard }}{{ $origins = prepend $origins (printf "https://%s" .) }}{{ end }}
{{- with $origins }}
- name: CONVEX_ALLOWED_ORIGINS
  value: {{ join "," . | quote }}
{{- end }}
{{- include "convex.controlPlaneEnv" . }}
{{- end -}}

{{- define "convex.controlPlaneEnv" -}}
{{- with .Values.controlPlane.tokenSecretRef.name }}
- name: CONVEX_CONTROL_PLANE_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ . | quote }}
      key: {{ default "control-plane-token" $.Values.controlPlane.tokenSecretRef.key | quote }}
{{- end }}
{{- end -}}

{{- define "convex.funrunAddr" -}}
http://{{ include "convex.funrunName" . }}.{{ .Release.Namespace }}.svc.cluster.local:{{ include "convex.listenPort" .Values.funrun.listen }}
{{- end -}}

{{- define "convex.insightsTokenSecretName" -}}
{{- default (include "convex.instanceSecretName" .) .Values.insights.tokenRef.name -}}
{{- end -}}

{{- define "convex.containerSecurityContext" -}}
runAsNonRoot: true
runAsUser: 1001
allowPrivilegeEscalation: false
capabilities:
  drop: ["ALL"]
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{- define "convex.backendContainer" -}}
{{- $ctx := .ctx -}}
- name: backend
  image: {{ include "convex.image" (dict "ctx" $ctx "spec" $ctx.Values.image) | quote }}
  imagePullPolicy: {{ $ctx.Values.image.pullPolicy }}
  ports:
    - { name: cloud, containerPort: 3210 }
  {{- $roleExtra := list }}
  {{- if eq .role "follower" }}{{ $roleExtra = $ctx.Values.ha.follower.extraEnv | default list }}{{ end }}
  {{- $overridden := dict }}
  {{- range $roleExtra }}{{ $_ := set $overridden .name true }}{{ end }}
  {{- $extraNames := deepCopy $overridden }}
  {{- range $ctx.Values.backend.extraEnv }}{{ $_ := set $extraNames .name true }}{{ end }}
  env:
    - name: CONVEX_BACKEND_ROLE
      value: {{ .role }}
    {{- $defaults := dict "DISABLE_BEACON" "true" "DATA_DIR" (include "convex.storageMountPath" $ctx) }}
    {{- if $ctx.Values.funrun.enabled }}{{ $_ := set $defaults "MAX_BACKEND_RPC_REQUEST_SIZE" "134217728" }}{{ end }}
    {{- range $name, $value := $defaults }}
    {{- if not (hasKey $extraNames $name) }}
    - name: {{ $name }}
      value: {{ $value | quote }}
    {{- end }}
    {{- end }}
    {{- include "convex.commonBackendEnv" $ctx | nindent 4 }}
    {{- if $ctx.Values.funrun.enabled }}
    - name: CONVEX_FUNRUN_ADDR
      value: {{ include "convex.funrunAddr" $ctx | quote }}
    - name: POD_IP
      valueFrom:
        fieldRef:
          fieldPath: status.podIP
    - name: CONVEX_FUNRUN_CALLBACK_URL
      value: "http://$(POD_IP):3210"
    {{- end }}
    {{- if $ctx.Values.insights.enabled }}
    {{- include "convex.usageSinkEnv" $ctx | nindent 4 }}
    {{- end }}
    {{- with include "convex.sharedTunableEnv" $ctx | trim }}{{ . | nindent 4 }}{{- end }}
    {{- with include "convex.backendTunableEnv" $ctx | trim }}{{ . | nindent 4 }}{{- end }}
    {{- range $ctx.Values.backend.extraEnv }}
    {{- if not (hasKey $overridden .name) }}
    {{- toYaml (list .) | nindent 4 }}
    {{- end }}
    {{- end }}
    {{- with $roleExtra }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
  volumeMounts:
    {{- include "convex.dataVolumeMount" $ctx | nindent 4 }}
  startupProbe:
    tcpSocket: { port: cloud }
    initialDelaySeconds: {{ .probeInitialDelaySeconds }}
    periodSeconds: 5
    failureThreshold: 32
  readinessProbe:
    httpGet: { path: /readyz, port: cloud }
    periodSeconds: 5
    failureThreshold: 3
  livenessProbe:
    httpGet: { path: /instance/leadership, port: cloud }
    periodSeconds: 20
  {{- with (index $ctx.Values.resources .resourcesKey) }}
  resources:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  securityContext:
    {{- include "convex.containerSecurityContext" $ctx | nindent 4 }}
{{- end -}}

{{- define "convex.usageSinkEnv" -}}
- name: CONVEX_USAGE_SINK_URL
  value: {{ required "insights.sinkUrl is required when insights.enabled" .Values.insights.sinkUrl | quote }}
- name: CONVEX_USAGE_SINK_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ include "convex.insightsTokenSecretName" . | quote }}
      key: {{ default "usage-token" .Values.insights.tokenRef.key | quote }}
{{- end -}}

{{- define "convex.sharedTunableEnv" -}}
{{- if include "convex.set" .Values.sizeLimits.writeBytes }}
- name: TRANSACTION_MAX_USER_WRITE_SIZE_BYTES
  value: {{ int64 .Values.sizeLimits.writeBytes | quote }}
{{- end }}
{{- if include "convex.set" .Values.sizeLimits.readBytes }}
- name: TRANSACTION_MAX_READ_SIZE_BYTES
  value: {{ int64 .Values.sizeLimits.readBytes | quote }}
{{- end }}
{{- if include "convex.set" .Values.allocator.arenaMax }}
- name: MALLOC_ARENA_MAX
  value: {{ int64 .Values.allocator.arenaMax | quote }}
{{- end }}
- name: V8_ACTION_USER_TIMEOUT_SECS
  value: {{ include "convex.actionUserTimeoutSeconds" . | quote }}
{{- end -}}

{{- define "convex.actionUserTimeoutSeconds" -}}
{{- ternary .Values.backend.actionUserTimeoutSeconds 600 (eq (include "convex.set" .Values.backend.actionUserTimeoutSeconds) "1") | int64 -}}
{{- end -}}

{{- define "convex.positive" -}}
{{- if lt (int64 .value) 1 -}}
{{- fail (printf "%s=%v must be positive: zero admits nothing while the probes stay green" .name .value) -}}
{{- end -}}
{{- end -}}

{{- define "convex.backendTunableEnv" -}}
{{- if include "convex.set" .Values.backend.concurrency.queries }}
{{- include "convex.positive" (dict "name" "backend.concurrency.queries" "value" .Values.backend.concurrency.queries) }}
- name: APPLICATION_MAX_CONCURRENT_QUERIES
  value: {{ int64 .Values.backend.concurrency.queries | quote }}
{{- end }}
{{- if include "convex.set" .Values.backend.concurrency.mutations }}
{{- include "convex.positive" (dict "name" "backend.concurrency.mutations" "value" .Values.backend.concurrency.mutations) }}
- name: APPLICATION_MAX_CONCURRENT_MUTATIONS
  value: {{ int64 .Values.backend.concurrency.mutations | quote }}
{{- end }}
{{- if include "convex.set" .Values.backend.concurrency.v8Actions }}
{{- include "convex.positive" (dict "name" "backend.concurrency.v8Actions" "value" .Values.backend.concurrency.v8Actions) }}
- name: APPLICATION_MAX_CONCURRENT_V8_ACTIONS
  value: {{ int64 .Values.backend.concurrency.v8Actions | quote }}
{{- end }}
{{- if include "convex.set" .Values.backend.httpTimeoutSeconds }}
- name: HTTP_SERVER_TIMEOUT_SECONDS
  value: {{ int64 .Values.backend.httpTimeoutSeconds | quote }}
{{- end }}
{{- if include "convex.set" .Values.backend.maxConcurrentRequests }}
{{- include "convex.positive" (dict "name" "backend.maxConcurrentRequests" "value" .Values.backend.maxConcurrentRequests) }}
- name: HTTP_SERVER_MAX_CONCURRENT_REQUESTS
  value: {{ int64 .Values.backend.maxConcurrentRequests | quote }}
{{- end }}
{{- if include "convex.set" .Values.backend.committerQueueSize }}
- name: COMMITTER_QUEUE_SIZE
  value: {{ int64 .Values.backend.committerQueueSize | quote }}
{{- end }}
{{- if .Values.backend.redactLogsToClient }}
- name: REDACT_LOGS_TO_CLIENT
  value: "1"
{{- end }}
{{- end -}}

{{- define "convex.funrunTunableEnv" -}}
{{- if include "convex.set" .Values.funrun.isolate.maxWorkers }}
- name: MAX_ISOLATE_WORKERS
  value: {{ int64 .Values.funrun.isolate.maxWorkers | quote }}
{{- end }}
{{- if include "convex.set" .Values.funrun.isolate.preloadWorkers }}
- name: ISOLATE_PRELOAD_WORKERS
  value: {{ int64 .Values.funrun.isolate.preloadWorkers | quote }}
{{- end }}
{{- if include "convex.set" .Values.funrun.isolate.heapUserMiB }}
- name: ISOLATE_MAX_USER_HEAP_SIZE
  value: {{ mul (int64 .Values.funrun.isolate.heapUserMiB) 1048576 | quote }}
{{- end }}
{{- if include "convex.set" .Values.funrun.isolate.heapExtraMiB }}
- name: ISOLATE_MAX_HEAP_EXTRA_SIZE
  value: {{ mul (int64 .Values.funrun.isolate.heapExtraMiB) 1048576 | quote }}
{{- end }}
{{- if include "convex.set" .Values.funrun.isolate.arrayBufferMiB }}
- name: ISOLATE_MAX_ARRAY_BUFFER_TOTAL_SIZE
  value: {{ mul (int64 .Values.funrun.isolate.arrayBufferMiB) 1048576 | quote }}
{{- end }}
{{- if include "convex.set" .Values.funrun.isolate.queueSize }}
- name: ISOLATE_QUEUE_SIZE
  value: {{ int64 .Values.funrun.isolate.queueSize | quote }}
{{- end }}
{{- if include "convex.set" .Values.funrun.isolate.activeThreads }}
- name: FUNRUN_ISOLATE_ACTIVE_THREADS
  value: {{ int64 .Values.funrun.isolate.activeThreads | quote }}
{{- end }}
{{- if include "convex.set" .Values.funrun.isolate.queueIdleTimeoutMs }}
- name: ISOLATE_QUEUE_IDLE_TIMEOUT_MS
  value: {{ int64 .Values.funrun.isolate.queueIdleTimeoutMs | quote }}
{{- end }}
{{- if include "convex.set" .Values.funrun.isolate.queueCongestedTimeoutMs }}
- name: ISOLATE_QUEUE_CONGESTED_TIMEOUT_MS
  value: {{ int64 .Values.funrun.isolate.queueCongestedTimeoutMs | quote }}
{{- end }}
{{- if include "convex.set" .Values.funrun.cache.indexBytes }}
- name: FUNRUN_INDEX_CACHE_SIZE
  value: {{ int64 .Values.funrun.cache.indexBytes | quote }}
{{- end }}
{{- if include "convex.set" .Values.funrun.cache.codeBytes }}
- name: FUNRUN_CODE_CACHE_SIZE
  value: {{ int64 .Values.funrun.cache.codeBytes | quote }}
{{- end }}
{{- if include "convex.set" .Values.funrun.cache.moduleBytes }}
- name: FUNRUN_MODULE_CACHE_SIZE
  value: {{ int64 .Values.funrun.cache.moduleBytes | quote }}
{{- end }}
{{- end -}}
