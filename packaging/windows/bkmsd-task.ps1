#requires -Version 5.1
[CmdletBinding()]
param(
    [Parameter(Mandatory, Position=0)]
    [ValidateSet('install','start','status','stop','uninstall')]
    [string]$Command,
    [string]$Exe,
    [string]$Config,
    [switch]$Forward
)
$ErrorActionPreference = 'Stop'

function Get-LocalFilePath([string]$Path) {
    $file = Get-Item -LiteralPath $Path -Force
    if ($file -isnot [System.IO.FileInfo] -or
        $file.FullName -notmatch '^[A-Za-z]:\\' -or
        $file.FullName.Substring(2) -match '[:%"\r\n]|\$\(') {
        throw 'Expected a local file without environment or task variable references.'
    }
    return $file.FullName
}

$sid = [System.Security.Principal.WindowsIdentity]::GetCurrent().User.Value
if ($Forward) {
    $name = "BKMSD-Forward-$sid"
    $marker = "BKMSD forward proxy v1 ($sid)"
    $mode = 'forward'
} else {
    $name = "BKMSD-Serve-$sid"
    $marker = "BKMSD fixed upstream proxy v1 ($sid)"
    $mode = 'serve'
}
$service = New-Object -ComObject Schedule.Service
$service.Connect()
$root = $service.GetFolder('\')

if ($Command -eq 'install') {
    if (!$Exe -or !$Config) { throw 'Install requires -Exe and -Config.' }
    $binary = Get-LocalFilePath $Exe
    $source = Get-LocalFilePath $Config
    if ([IO.Path]::GetExtension($binary) -ne '.exe') { throw 'Expected an .exe file.' }

    $definition = $service.NewTask(0)
    $definition.RegistrationInfo.Description = $marker
    $definition.Principal.UserId = $sid
    $definition.Principal.LogonType = 3 # TASK_LOGON_INTERACTIVE_TOKEN
    $definition.Principal.RunLevel = 0 # TASK_RUNLEVEL_LUA
    $definition.Settings.ExecutionTimeLimit = 'PT0S'
    $definition.Settings.DisallowStartIfOnBatteries = $false
    $definition.Settings.StopIfGoingOnBatteries = $false
    $definition.Settings.MultipleInstances = 2 # TASK_INSTANCES_IGNORE_NEW
    $trigger = $definition.Triggers.Create(9) # TASK_TRIGGER_LOGON
    $trigger.UserId = $sid
    $action = $definition.Actions.Create(0) # TASK_ACTION_EXEC
    $action.Path = $binary
    $action.Arguments = '--config "{0}" {1}' -f $source, $mode
    if ($Forward) { $action.Arguments += ' --no-prompt' }
    $action.WorkingDirectory = [IO.Path]::GetDirectoryName($source)
    # TASK_CREATE only. Registration fails atomically if the name already exists.
    $null = $root.RegisterTaskDefinition($name, $definition, 2, $sid, $null, 3)
    return
}

$task = $root.GetTask($name)
if ($task.Definition.RegistrationInfo.Description -cne $marker) {
    throw 'Unexpected task owner marker. Refusing to manage this task.'
}
switch ($Command) {
    'start' { $null = $task.Run($null) }
    'status' {
        [pscustomobject]@{
            Name = $name
            State = @('Unknown','Disabled','Queued','Ready','Running')[[int]$task.State]
            LastRunTime = $task.LastRunTime
            LastResult = $task.LastTaskResult
        }
    }
    'stop' { $task.Stop(0) }
    'uninstall' {
        if ($task.State -in 2,4) { $task.Stop(0) }
        $root.DeleteTask($name, 0)
    }
}
