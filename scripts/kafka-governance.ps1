<#
.SYNOPSIS
    Script replicable de gobernanza e inspección de Apache Kafka para Pedidos360 (EP5).
.DESCRIPTION
    Permite crear e inicializar los tópicos oficiales con sus parámetros de retención y cleanup.policy,
    actualizar configuraciones en caliente e inspeccionar tópicos y Consumer Groups de forma repetible.
.EXAMPLE
    .\kafka-governance.ps1 -Action bootstrap
    .\kafka-governance.ps1 -Action list-topics
    .\kafka-governance.ps1 -Action update-retention -Topic pedidos360.ordenes.eventos -RetentionMs 864000000
    .\kafka-governance.ps1 -Action inspect-groups
#>
param(
    [ValidateSet('bootstrap', 'list-topics', 'describe-topics', 'update-retention', 'inspect-groups')]
    [string]$Action = 'bootstrap',
    [string]$ContainerName = 'pedidos360-kafka',
    [string]$BootstrapServer = 'localhost:9092',
    [string]$Topic = 'pedidos360.ordenes.eventos',
    [long]$RetentionMs = 604800000
)

$ErrorActionPreference = 'Stop'

function Invoke-KafkaCli([string[]]$CliArgs) {
    & docker exec $ContainerName @CliArgs
}

switch ($Action) {
    'bootstrap' {
        Write-Host "=== Inicializando tópicos de Pedidos360 con parámetros de gobernanza ==="
        Invoke-KafkaCli @('kafka-topics', '--bootstrap-server', $BootstrapServer, '--create', '--if-not-exists',
            '--topic', 'pedidos360.ordenes.eventos', '--partitions', '3', '--replication-factor', '1',
            '--config', 'retention.ms=604800000', '--config', 'cleanup.policy=delete', '--config', 'min.insync.replicas=1')

        Invoke-KafkaCli @('kafka-topics', '--bootstrap-server', $BootstrapServer, '--create', '--if-not-exists',
            '--topic', 'pedidos360.ordenes.eventos.DLT', '--partitions', '3', '--replication-factor', '1',
            '--config', 'retention.ms=1209600000', '--config', 'cleanup.policy=delete')

        Invoke-KafkaCli @('kafka-topics', '--bootstrap-server', $BootstrapServer, '--create', '--if-not-exists',
            '--topic', 'pedidos360.inventario.eventos', '--partitions', '3', '--replication-factor', '1',
            '--config', 'retention.ms=259200000', '--config', 'cleanup.policy=compact,delete')

        Invoke-KafkaCli @('kafka-topics', '--bootstrap-server', $BootstrapServer, '--create', '--if-not-exists',
            '--topic', 'pedidos360.inventario.eventos.DLT', '--partitions', '3', '--replication-factor', '1',
            '--config', 'retention.ms=1209600000', '--config', 'cleanup.policy=delete')
        Write-Host "Tópicos verificados exitosamente."
    }
    'list-topics' {
        Invoke-KafkaCli @('kafka-topics', '--bootstrap-server', $BootstrapServer, '--list')
    }
    'describe-topics' {
        foreach ($t in @('pedidos360.ordenes.eventos', 'pedidos360.inventario.eventos')) {
            Write-Host "`n--- Tópico: $t ---"
            Invoke-KafkaCli @('kafka-topics', '--bootstrap-server', $BootstrapServer, '--describe', '--topic', $t)
            Invoke-KafkaCli @('kafka-configs', '--bootstrap-server', $BootstrapServer, '--entity-type', 'topics', '--entity-name', $t, '--describe')
        }
    }
    'update-retention' {
        Write-Host "Actualizando retention.ms=$RetentionMs en tópico $Topic..."
        Invoke-KafkaCli @('kafka-configs', '--bootstrap-server', $BootstrapServer, '--entity-type', 'topics',
            '--entity-name', $Topic, '--alter', '--add-config', "retention.ms=$RetentionMs")
    }
    'inspect-groups' {
        Write-Host "=== Consumer Groups Registrados ==="
        Invoke-KafkaCli @('kafka-consumer-groups', '--bootstrap-server', $BootstrapServer, '--list')
        Write-Host "`n=== Detalle de Offsets, Particiones y Lag ==="
        Invoke-KafkaCli @('kafka-consumer-groups', '--bootstrap-server', $BootstrapServer, '--all-groups', '--describe')
    }
}
