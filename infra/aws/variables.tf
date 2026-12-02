variable "aws_region" {
  description = "Região do bucket. Use a MESMA região da conta Snowflake para evitar custo de transferência."
  type        = string
  default     = "us-east-1"
}

variable "bucket_name" {
  description = "Nome globalmente único do bucket do data lake."
  type        = string
}

# --- Preenchidos em fases (ver README, seção "Ordem de aplicação") ---------
# Dependência circular: o Snowflake só informa o principal que vai assumir a
# role DEPOIS que a storage integration existe, e a integration precisa do
# ARN da role. Por isso estas variáveis começam vazias.

variable "snowflake_iam_user_arn" {
  description = "STORAGE_AWS_IAM_USER_ARN do DESC INTEGRATION BANK_S3_INT (fase 2)."
  type        = string
  default     = ""
}

variable "snowflake_external_id" {
  description = "STORAGE_AWS_EXTERNAL_ID do DESC INTEGRATION BANK_S3_INT (fase 2)."
  type        = string
  default     = ""
}

variable "snowpipe_sqs_arn" {
  description = "notification_channel do SHOW PIPES (fase 3). Vazio = sem notificação ainda."
  type        = string
  default     = ""
}
