{{- define "mirrorjam.fullname" -}}
{{- printf "%s-mirrorjam" .Release.Name | trunc 50 | trimSuffix "-" -}}
{{- end -}}
