<#
.SYNOPSIS
PowerShell runner for standalone skill repository dvo-message-broker-kafka-rabbitmq.
#>
[CmdletBinding()]
param(
    [ValidateSet('Info', 'Checklist', 'Template', 'Validate', 'InstallLocal')]
    [string]$Mode = 'Info',
    [string]$Path = '',
    [string]$TargetDir = '.agents/skills/dvo-message-broker-kafka-rabbitmq'
)

$ErrorActionPreference = 'Stop'
$SkillId = '146'
$SkillSlug = 'dvo-message-broker-kafka-rabbitmq'
$RepoUrl = 'https://github.com/vbc-official/dvo-message-broker-kafka-rabbitmq.git'

$RequiredInputs = @(
    @{ Field = 'Broker Engine'; Detail = 'Apache Kafka (MSK/Confluent/Strimzi) or RabbitMQ (Quorum/Classic queues).' },
    @{ Field = 'Throughput & Ordering'; Detail = 'Peak messages/sec, average payload size, and ordering key requirements (e.g., user_id).' },
    @{ Field = 'Delivery & Retry SLA'; Detail = 'Acceptable processing latency, retry backoff schedule, and max retry attempts.' },
    @{ Field = 'Retention & Storage'; Detail = 'Topic retention hours/bytes, replication factor, and min.insync.replicas.' }
)
$Checklist = @(
    'Topic/queue configuration with durability settings and partition sizing rationale',
    'Tuned consumer prefetch/poll config and idempotency strategy',
    'Retry + Dead Letter Queue topology with diagnostic headers',
    'Consumer lag/DLQ alerts and tested DLQ replay procedure'
)

switch ($Mode) {
    'Info' {
        [PSCustomObject]@{
            Id = $SkillId
            Slug = $SkillSlug
            Title = 'Operating Kafka and RabbitMQ Partitions, Consumers, and DLQs'
            Category = 'Cloud, DevOps & Platform'
            RequiredInputs = $RequiredInputs.Count
            ChecklistItems = $Checklist.Count
            CloneCommand = "git clone $RepoUrl $TargetDir"
        } | Format-List
    }
    'Checklist' {
        for ($i = 0; $i -lt $Checklist.Count; $i++) {
            Write-Output ("{0}. [ ] {1}" -f ($i + 1), $Checklist[$i])
        }
    }
    'Template' {
        $outPath = if ($Path) { $Path } else { "$SkillSlug-input.json" }
        $tpl = [ordered]@{}
        foreach ($item in $RequiredInputs) { $tpl[$item.Field] = '' }
        $tpl | ConvertTo-Json -Depth 4 | Set-Content -Path $outPath -Encoding UTF8
        Write-Output "Created template at $outPath"
    }
    'Validate' {
        if (-not $Path -or -not (Test-Path $Path)) { throw "Provide an existing JSON file via -Path." }
        $payload = Get-Content -Path $Path -Raw -Encoding UTF8 | ConvertFrom-Json
        $missing = @()
        $present = @()
        foreach ($item in $RequiredInputs) {
            $f = $item.Field
            $val = $payload.$f
            if ($null -eq $val -or [string]::IsNullOrWhiteSpace([string]$val)) { $missing += $f } else { $present += $f }
        }
        [PSCustomObject]@{ Skill = $SkillSlug; Ready = ($missing.Count -eq 0); Present = $present; Missing = $missing } | ConvertTo-Json -Depth 4
        if ($missing.Count -gt 0) { exit 2 }
    }
    'InstallLocal' {
        git clone $RepoUrl $TargetDir
    }
}
