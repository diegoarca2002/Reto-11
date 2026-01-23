# Taller 3: Spark & Arquitectura Medallion con Quality Gate

**Autores:**  
- Diego Arturo Castro Beltran
- Juan Camilo Ortiz

**Fecha:** 23 de enero de 2026  
**Curso:** Módulo 3 - Apache Spark  
**Institución:** Universidad Santo Tomas

---

## 📋 Resumen Ejecutivo

Este taller implementó un pipeline completo de datos siguiendo la **Arquitectura Medallion** (Bronce-Plata-Oro) utilizando Apache Spark y Delta Lake. El reto principal consistió en desarrollar una **Puerta de Calidad (Quality Gate)** que separa datos válidos de inválidos, enviándolos a una capa de Cuarentena para auditoría en lugar de eliminarlos.

### Resultados Clave:
- **Total de registros procesados:** 1,810,767
- **Datos válidos (Plata):** 902,725 (49.9%)
- **Datos inválidos (Cuarentena):** 908,042 (50.1%)
- **Top departamento por contratación:** Bogotá D.C. con $64.58 billones

---

## 🎯 Objetivos del Taller

1. **Infraestructura**: Desplegar un clúster Spark distribuido usando Docker (Master, Worker, Jupyter)
2. **Arquitectura Medallion**: Implementar las capas Bronce (datos crudos), Plata (datos limpios) y Oro (agregaciones)
3. **Quality Gate**: Desarrollar un sistema de validación que preserve datos corruptos para auditoría

---

## 🏗️ Arquitectura Implementada

### Infraestructura Docker

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│   Jupyter   │────▶│Spark Master │◀────│Spark Worker │
│   (Driver)  │     │   :8080     │     │  (Executor) │
└─────────────┘     └─────────────┘     └─────────────┘
      ▲                    │                    │
      │                    ▼                    │
      └──────────── Delta Lake Storage ─────────┘
```

**Servicios desplegados:**
- **Spark Master**: Coordinador del clúster (puerto 8080)
- **Spark Worker**: 2 cores, 2GB RAM para procesamiento
- **Jupyter Lab**: Entorno de desarrollo (puerto 8888)

### Arquitectura de Datos (Medallion)

```
CSV (1.8M registros)
    │
    ▼
┌─────────────────┐
│  BRONCE         │ Datos crudos en Delta Lake
│  1,810,767      │ Sin transformaciones
└────────┬────────┘
         │
         ├─────────────┐
         │             │
         ▼             ▼
┌─────────────┐  ┌──────────────┐
│  PLATA      │  │ CUARENTENA   │
│  902,725    │  │  908,042     │
│  (Válidos)  │  │ (Inválidos)  │
└──────┬──────┘  └──────────────┘
       │
       ▼
┌─────────────┐
│  ORO        │ Top 10 departamentos
│  10 registros│ Agregaciones
└─────────────┘
```

---

## 🔧 Implementación Técnica

### Pipeline de Transformación

#### 1. Capa Bronce (Ingesta)
```python
# Lectura del CSV con normalización de columnas
df_raw = spark.read.csv("SECOP_II_Contratos_Electronicos.csv")
nuevas_columnas = [re.sub(r'[^a-z0-9_]', '_', c.lower()) 
                   for c in df_raw.columns]
df_raw.toDF(*nuevas_columnas).write.format("delta").save("bronze/secop")
```

**Desafíos resueltos:**
- Nombres de columnas con caracteres especiales incompatibles con Delta Lake
- Encoding UTF-8 para caracteres especiales en español

#### 2. Capa Plata + Quality Gate (Transformación)

**Reglas de Calidad Implementadas:**

| Regla | Condición | Motivo de Rechazo |
|-------|-----------|-------------------|
| Precio válido | `precio_base IS NULL` | `precio_nulo` |
| Precio mínimo | `precio_base <= 1000` | `precio_muy_bajo` |
| Fecha requerida | `fecha_firma IS NULL` | `fecha_nula` |
| Departamento válido | `departamento IS NULL` | `departamento_nulo` |

**Código del Quality Gate:**
```python
df_with_quality = df_transformed.withColumn("motivo_rechazo", 
    when(col("precio_base").isNull(), "precio_nulo")
    .when(col("precio_base") <= 1000, "precio_muy_bajo")
    .when(col("fecha_firma").isNull(), "fecha_nula")
    .otherwise(None))

# Separación en dos flujos
df_silver = df_with_quality.filter(col("motivo_rechazo").isNull())
df_quarantine = df_with_quality.filter(col("motivo_rechazo").isNotNull())
```

**Transformaciones aplicadas:**
- Conversión de `valor_del_contrato` de String ("$12,000,000") a Double (12000000.0)
- Parsing de fechas de formato "MM/dd/yyyy" a tipo Date
- Limpieza de caracteres especiales ($, comas)

#### 3. Capa Oro (Analítica)
```python
df_gold = df_silver.groupBy("departamento") \
    .agg(sum("precio_base").alias("total_contratado")) \
    .orderBy(desc("total_contratado")).limit(10)
```

---

## 📊 Resultados del Quality Gate

### Distribución de Datos

```
Total procesados:    1,810,767 (100.0%)
├── Válidos:           902,725 (49.9%)
└── Inválidos:         908,042 (50.1%)
```

### Análisis de Datos Rechazados

| Motivo de Rechazo | Cantidad | Porcentaje |
|-------------------|----------|------------|
| `precio_nulo` | 754,129 | 83.0% |
| `precio_muy_bajo` | 153,911 | 17.0% |
| `fecha_nula` | 2 | <0.01% |
| **TOTAL** | **908,042** | **100%** |

**Hallazgos:**
- El 83% de los rechazos se debe a contratos sin valor asignado (en licitación o cancelados)
- 153,911 contratos tienen valores menores a $1,000 (posiblemente errores de captura)
- Solo 2 registros carecen de fecha de firma

---

## 💰 Análisis de Contratación por Departamento

### Top 10 Departamentos

| Ranking | Departamento | Total Contratado | % del Total |
|---------|--------------|------------------|-------------|
| 🥇 | Distrito Capital de Bogotá | $64,581,770,000,000 | 42.1% |
| 🥈 | Antioquia | $31,416,070,000,000 | 20.5% |
| 🥉 | Valle del Cauca | $12,404,170,000,000 | 8.1% |
| 4 | Cauca | $7,851,509,000,000 | 5.1% |
| 5 | Cundinamarca | $7,306,896,000,000 | 4.8% |
| 6 | Bolívar | $5,257,670,000,000 | 3.4% |
| 7 | Atlántico | $5,238,514,000,000 | 3.4% |
| 8 | Santander | $4,760,561,000,000 | 3.1% |
| 9 | Boyacá | $4,172,358,000,000 | 2.7% |
| 10 | Risaralda | $3,823,175,000,000 | 2.5% |

**Observaciones:**
- Bogotá D.C. concentra más del 42% de la contratación pública total
- Los 3 departamentos principales (Bogotá, Antioquia, Valle) representan el 70.7% del total
- Existe alta centralización de recursos en regiones urbanas principales

---

## 🎓 Conclusiones

### Técnicas

1. **Arquitectura Medallion**: La separación en capas (Bronce-Plata-Oro) permite mantener trazabilidad completa del proceso de transformación, facilitando debugging y auditoría.

2. **Quality Gate**: La implementación de validaciones tempranas con preservación de datos inválidos en Cuarentena es superior a la eliminación directa, permitiendo:
   - Auditoría de procesos de captura
   - Identificación de patrones de errores
   - Posible recuperación de datos corregidos

3. **Delta Lake**: El uso de formato Delta proporciona:
   - ACID transactions para consistencia
   - Time travel para versionamiento
   - Schema evolution con `overwriteSchema`
   - Mejor rendimiento que CSV/Parquet plano

4. **Spark Distribuido**: Aunque el dataset (1.8M registros) es manejable en memoria, la arquitectura preparada escala a billones de registros simplemente agregando más Workers.

### De Negocio

1. **Calidad de Datos**: El 50% de registros inválidos indica problemas significativos en los sistemas de captura de SECOP II. Se recomienda:
   - Validación en el origen (frontend)
   - Capacitación a funcionarios de contratación
   - Auditoría de procesos internos

2. **Centralización Presupuestal**: La concentración del 42% de recursos en Bogotá sugiere desequilibrio regional. Esto podría:
   - Perpetuar desigualdades territoriales
   - Subutilizar capacidades productivas regionales
   - Generar sobrecarga administrativa en la capital

3. **Contratos de Bajo Valor**: 153,911 contratos con valores < $1,000 podrían ser:
   - Errores de digitación
   - Anticipos o pagos parciales mal registrados
   - Necesidad de revisión de procedimientos

### Recomendaciones

**Para Ingeniería de Datos:**
- Implementar alertas automáticas cuando el porcentaje de cuarentena supere el 10%
- Desarrollar dashboard de monitoreo de calidad en tiempo real
- Crear proceso ETL inverso para corregir datos en cuarentena

**Para Contratación Pública:**
- Fortalecer controles de calidad en sistemas transaccionales
- Establecer validaciones obligatorias antes de guardar registros
- Capacitar usuarios en diligenciamiento de información contractual

---

## 🚀 Tecnologías Utilizadas

- **Apache Spark 3.5.0**: Motor de procesamiento distribuido
- **Delta Lake 3.0.0**: Capa de almacenamiento ACID
- **PySpark**: API de Python para Spark
- **Docker Compose**: Orquestación de contenedores
- **Jupyter Lab**: Entorno de desarrollo interactivo
- **Python 3.11**: Lenguaje de programación

---

## 📚 Referencias

1. Databricks. (2023). *Medallion Architecture*. https://www.databricks.com/glossary/medallion-architecture
2. Apache Spark Documentation. (2024). *Structured Streaming + Kafka Integration Guide*.
3. Delta Lake Documentation. (2024). *Table Utility Commands*.
4. SECOP II - Colombia Compra Eficiente. *Portal de Contratación Pública*.

---

## 🤝 Contribuciones

**Diego Arturo Castro:**

**Juan Camilo Ortiz:**


---

**Anexos:**
- Código fuente: `/notebooks/`
- Datos generados: `/data/lakehouse/`
- Logs de ejecución: Disponibles en Spark UI (http://localhost:8080)