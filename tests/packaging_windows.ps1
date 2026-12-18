$ErrorActionPreference = 'Stop'
$scriptPath = (Resolve-Path packaging/windows/bkmsd-task.ps1).Path
$errors = $null
$null = [System.Management.Automation.Language.Parser]::ParseFile($scriptPath, [ref]$null, [ref]$errors)
if ($errors) { throw ($errors -join "`n") }

# Shadow COM creation in the child script's command lookup scope.
function New-Object([string]$ComObject) {
    if ($ComObject -cne 'Schedule.Service') { throw "Unexpected COM request: $ComObject" }
    return $scheduler
}
function Assert-Equal($actual, $expected) {
    if ($actual -cne $expected) { throw "Expected [$expected], got [$actual]" }
}

$scheduler = [pscustomobject]@{
    Definition = $null
    State = 4
    Calls = @()
    Registration = $null
}
$scheduler | Add-Member ScriptMethod NewTask {
    $this.Definition = @{
        RegistrationInfo = @{}; Principal = @{}; Settings = @{}
        Triggers = [pscustomobject]@{ Item = @{} }
        Actions = [pscustomobject]@{ Item = @{} }
    }
    $this.Definition.Triggers | Add-Member ScriptMethod Create {
        if ($args[0] -ne 9) { throw 'Expected logon trigger' }
        return $this.Item
    }
    $this.Definition.Actions | Add-Member ScriptMethod Create {
        if ($args[0] -ne 0) { throw 'Expected executable action' }
        return $this.Item
    }
    return $this.Definition
}
$scheduler | Add-Member ScriptMethod Connect {}
$scheduler | Add-Member ScriptMethod GetFolder {
    if ($args[0] -ne '\') { throw 'Expected root folder' }
    return $this
}
$scheduler | Add-Member ScriptMethod RegisterTaskDefinition { $this.Registration = $args }
$scheduler | Add-Member ScriptMethod GetTask {
    if ($args[0] -cne $this.Registration[0]) { throw 'Wrong task name' }
    return $this
}
$scheduler | Add-Member ScriptMethod Run { $this.Calls += 'run' }
$scheduler | Add-Member ScriptMethod Stop { $this.Calls += "stop $($args[0])" }
$scheduler | Add-Member ScriptMethod DeleteTask { $this.Calls += "delete $($args[0]) $($args[1])" }

$dir = Join-Path ([IO.Path]::GetTempPath()) "BKMSD test $([guid]::NewGuid())"
$null = [IO.Directory]::CreateDirectory($dir)
try {
    $exe = Join-Path $dir 'proxy test.exe'
    $configDir = Join-Path $dir 'config files'
    $null = [IO.Directory]::CreateDirectory($configDir)
    $config = Join-Path $configDir 'proxy test.toml'
    [IO.File]::WriteAllText($exe, '')
    [IO.File]::WriteAllText($config, '')
    $sid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
    $serveMarker = "BKMSD fixed upstream proxy v1 ($sid)"
    $forwardMarker = "BKMSD forward proxy v1 ($sid)"
    foreach ($mode in 'serve', 'forward') {
        $scheduler.Calls = @()
        $scheduler.Registration = $null
        $scheduler.Definition = $null
        $options = @{}
        $name = "BKMSD-Serve-$sid"
        $marker = $serveMarker
        $otherMarker = $forwardMarker
        if ($mode -eq 'forward') {
            $options = @{ Forward = $true }
            $name = "BKMSD-Forward-$sid"
            $marker = $forwardMarker
            $otherMarker = $serveMarker
        }
        & $scriptPath install @options -Exe $exe -Config $config
        Assert-Equal ($scheduler.Calls -join ',') ""
        $reg = $scheduler.Registration
        Assert-Equal $reg[0] $name
        Assert-Equal $reg[2] 2
        Assert-Equal $reg[3] $sid
        Assert-Equal $reg[4] $null
        Assert-Equal $reg[5] 3
        $definition = $reg[1]
        Assert-Equal $definition.RegistrationInfo.Description $marker
        Assert-Equal $definition.Principal.UserId $sid
        Assert-Equal $definition.Principal.RunLevel 0
        Assert-Equal $definition.Principal.LogonType 3
        Assert-Equal $definition.Triggers.Item.UserId $sid
        $action = $definition.Actions.Item
        Assert-Equal $action.Path $exe
        $expectedArguments = '--config "{0}" {1}' -f $config, $mode
        if ($mode -eq 'forward') { $expectedArguments += ' --no-prompt' }
        Assert-Equal $action.Arguments $expectedArguments
        Assert-Equal $action.WorkingDirectory $configDir

        & $scriptPath start @options
        Assert-Equal ($scheduler.Calls -join ',') "run"
        $status = & $scriptPath status @options
        Assert-Equal $status.Name $name
        Assert-Equal $status.State 'Running'
        Assert-Equal ($scheduler.Calls -join ',') "run"
        & $scriptPath stop @options
        Assert-Equal ($scheduler.Calls -join ',') "run,stop 0"
        & $scriptPath uninstall @options
        Assert-Equal ($scheduler.Calls -join ',') "run,stop 0,stop 0,delete $name 0"
        $definition.RegistrationInfo.Description = $otherMarker
        try {
            & $scriptPath uninstall @options
            throw "Unexpected uninstall success"
        } catch {
            if ($_.Exception.Message -notlike "Unexpected task owner marker*") { throw }
        }
        Assert-Equal ($scheduler.Calls -join ',') "run,stop 0,stop 0,delete $name 0"
    }
} finally {
    Remove-Item -LiteralPath $dir -Recurse -Force
}
