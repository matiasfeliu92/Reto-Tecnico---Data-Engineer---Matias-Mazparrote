# Modelo dimensional (Fase 3)

## Grain de la tabla de hechos
Una fila por transaccion procesada (`transaction_id`) proveniente de `processed/` y `suspicious/`.

## Tablas

### fact_transactions
- PK: `transaction_id`
- FKs: `time_key`, `user_id`, `merchant_id`, `payment_method_key`
- Medidas: `amount`
- Atributos de estado/fraude: `status`, `is_suspicious`, `suspicious_reason`, `response_code`, `processing_time_ms`

### dim_users
- PK: `user_id`
- Perfil de riesgo y estado KYC.

### dim_merchants
- PK: `merchant_id`
- Categoria, tamano y estado del comercio.

### dim_payment_methods
- PK surrogate: `payment_method_key`
- Natural key: (`payment_method`, `payment_provider`).

### dim_time
- PK: `time_key` (YYYYMMDDHHMMSS)
- Atributos calendario para analitica temporal.

## Consultas objetivo
1. Fraude por pais y hora.
2. Top merchants con mayor monto sospechoso.
3. Tasa de declines por metodo de pago.
4. Tendencias por dia/hora.
