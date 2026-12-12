{{- define "mirrorjam.fullname" -}}
{{- printf "%s-mirrorjam" .Release.Name | trunc 50 | trimSuffix "-" -}}
{{- end -}}

{{- define "mirrorjam.image" -}}
{{- if .Values.image.digest -}}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository .Values.image.tag -}}
{{- end -}}
{{- end -}}
