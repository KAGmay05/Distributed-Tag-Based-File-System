<#
.SYNOPSIS
Simula fallos en los nodos del cluster de Docker (deploy/docker-compose.yml).

.DESCRIPTION
  kill    <nodo>   lo mata de golpe, como si se fuera la luz
  stop    <nodo>   lo apaga con orden, como un apagado normal
  freeze  <nodo>   lo congela: sigue "encendido" pero no contesta nada
  isolate <nodo>   lo desconecta de la red: no ve a nadie y nadie lo ve
  restore [nodo]   lo devuelve a la normalidad; sin nodo, a todos
  status           muestra cómo está cada nodo

.EXAMPLE
.\fault.ps1 kill node3
.\fault.ps1 restore node3
.\fault.ps1 status
#>
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet('kill', 'stop', 'freeze', 'isolate', 'restore', 'status')]
    [string]$Action,

    [Parameter(Position = 1)]
    [string]$Node
)

$Network = 'tagfs'
$Nodes = @('node1', 'node2', 'node3', 'node4', 'node5')

# Ejecuta docker y para el script si falla. PowerShell no se detiene solo
# cuando un programa externo devuelve un error.
function Invoke-Docker {
    & docker @args
    if ($LASTEXITCODE -ne 0) {
        throw "falló: docker $($args -join ' ')"
    }
}

# Devuelve el estado del contenedor (running, paused, exited...) y si está
# conectado a la red del cluster.
function Get-NodeState([string]$Name) {
    $status = & docker inspect -f '{{.State.Status}}' $Name 2>$null
    if ($LASTEXITCODE -ne 0) {
        return [pscustomobject]@{ Node = $Name; Status = 'no existe'; Connected = $false }
    }
    $networks = & docker inspect -f '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}} {{end}}' $Name
    [pscustomobject]@{ Node = $Name; Status = $status; Connected = (" $networks " -like "* $Network *") }
}

function Restore-Node([string]$Name) {
    $state = Get-NodeState $Name
    if ($state.Status -eq 'no existe') {
        throw "$Name no existe: enciende el cluster con 'docker compose up -d' desde deploy"
    }
    if (-not $state.Connected) {
        Invoke-Docker network connect $Network $Name
        "$Name vuelve a la red"
    }
    if ($state.Status -eq 'paused') {
        Invoke-Docker unpause $Name | Out-Null
        "$Name descongelado"
    }
    elseif ($state.Status -ne 'running') {
        Invoke-Docker start $Name | Out-Null
        "$Name encendido"
    }
    if ($state.Connected -and $state.Status -eq 'running') {
        "$Name ya estaba bien"
    }
}

if ($Action -ne 'status' -and -not ($Action -eq 'restore' -and -not $Node)) {
    if ($Nodes -notcontains $Node) {
        throw "nodo no válido: '$Node'. Usa uno de: $($Nodes -join ', ')"
    }
}

switch ($Action) {
    'kill' {
        Invoke-Docker kill $Node | Out-Null
        "$Node muerto (SIGKILL). Para volver: .\fault.ps1 restore $Node"
    }
    'stop' {
        Invoke-Docker stop $Node | Out-Null
        "$Node apagado con orden. Para volver: .\fault.ps1 restore $Node"
    }
    'freeze' {
        Invoke-Docker pause $Node | Out-Null
        "$Node congelado. Para volver: .\fault.ps1 restore $Node"
    }
    'isolate' {
        Invoke-Docker network disconnect $Network $Node
        "$Node aislado de la red. Para volver: .\fault.ps1 restore $Node"
    }
    'restore' {
        $targets = if ($Node) { @($Node) } else { $Nodes }
        foreach ($name in $targets) { Restore-Node $name }
    }
    'status' {
        $Nodes | ForEach-Object { Get-NodeState $_ } |
            Select-Object Node, Status, @{ Name = 'EnLaRed'; Expression = { if ($_.Connected) { 'sí' } else { 'no' } } } |
            Format-Table -AutoSize
    }
}
