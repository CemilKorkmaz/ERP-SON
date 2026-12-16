# Elevated installer lifecycle. Fixed machine-wide roots; no credentials on argv.
[CmdletBinding()]
param(
    [Parameter(Mandatory=$true)][ValidateSet('prepare','install','uninstall','check')][string]$Action,
    [Parameter(Mandatory=$true)][string]$InstallRoot,
    [Parameter(Mandatory=$true)][string]$DataRoot,
    [string]$StateFile,
    [string]$DiagnosticFile
)
$ErrorActionPreference = 'Stop'
# Setup invokes Windows PowerShell 5.1, even when launched from pwsh 7.
# Never autoload modules from the parent shell or user-controlled module paths.
$env:PSModulePath = [IO.Path]::Combine($PSHOME, 'Modules')
Set-StrictMode -Version Latest
$Name = 'ForgeOSGateway'
$AdminSid = [System.Security.Principal.SecurityIdentifier]::new('S-1-5-32-544')
$SystemSid = [System.Security.Principal.SecurityIdentifier]::new('S-1-5-18')
$UsersSid = [System.Security.Principal.SecurityIdentifier]::new('S-1-5-32-545')
$ServiceSid = [System.Security.Principal.SecurityIdentifier]::new(
    'S-1-5-80-' + ((0..4 | ForEach-Object {
        $sha = [System.Security.Cryptography.SHA1]::Create()
        try { [BitConverter]::ToUInt32($sha.ComputeHash([Text.Encoding]::Unicode.GetBytes($Name.ToUpperInvariant())), $_*4) }
        finally { $sha.Dispose() }
    }) -join '-'))
$ExpectedInstall = Join-Path $env:ProgramFiles 'ForgeOS Gateway'
$ExpectedData = Join-Path $env:ProgramData 'ForgeOSGateway'
$ServiceExe = Join-Path $ExpectedInstall 'Service\ForgeOS-Gateway-Service.exe'
$Profile = Join-Path $ExpectedData 'commissioning.json'
$Data = Join-Path $ExpectedData 'production-data'
$BinPath = '"' + $ServiceExe + '" --config "' + $Profile + '" --service-name ' + $Name
$Sc = Join-Path $env:SystemRoot 'System32\sc.exe'

function Assert-Admin {
    $principal = [Security.Principal.WindowsPrincipal]::new([Security.Principal.WindowsIdentity]::GetCurrent())
    if (!$principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) { throw 'Administrator required' }
}
function Assert-Directory([string]$Path) {
    $item = Get-Item -LiteralPath $Path -Force
    if (!$item.PSIsContainer -or ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) { throw 'Invalid directory' }
}
function New-Rule($Sid,$Rights) {
    return [Security.AccessControl.FileSystemAccessRule]::new($Sid,$Rights,
        [Security.AccessControl.InheritanceFlags]'ContainerInherit,ObjectInherit',
        [Security.AccessControl.PropagationFlags]::None,[Security.AccessControl.AccessControlType]::Allow)
}
function New-DirectoryAcl([bool]$WritableService,[bool]$PublicRead) {
    $acl = [Security.AccessControl.DirectorySecurity]::new()
    $acl.SetAccessRuleProtection($true,$false)
    $acl.SetOwner($AdminSid)
    $acl.AddAccessRule((New-Rule $AdminSid 'FullControl'))
    $acl.AddAccessRule((New-Rule $SystemSid 'FullControl'))
    $rights = if ($WritableService) { 'Modify' } else { 'ReadAndExecute' }
    $acl.AddAccessRule((New-Rule $ServiceSid $rights))
    if ($PublicRead) { $acl.AddAccessRule((New-Rule $UsersSid 'ReadAndExecute')) }
    return $acl
}
function Assert-Acl([string]$Path,[bool]$WritableService,[bool]$PublicRead,[bool]$Root=$false) {
    $item = Get-Item -LiteralPath $Path -Force
    if ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) { throw 'Reparse points are not supported' }
    # Native .NET Framework security APIs avoid Microsoft.PowerShell.Security
    # module autoloading and preserve the exact ACL verification below.
    $sections = [Security.AccessControl.AccessControlSections]::Access -bor [Security.AccessControl.AccessControlSections]::Owner
    $acl = if ($item.PSIsContainer) {
        [IO.Directory]::GetAccessControl($Path,$sections)
    } else {
        [IO.File]::GetAccessControl($Path,$sections)
    }
    if ($Root -and (!$acl.AreAccessRulesProtected -or $acl.GetOwner([Security.Principal.SecurityIdentifier]).Value -notin @($AdminSid.Value,$SystemSid.Value))) {
        throw 'Unsafe installation root ownership or inheritance'
    }
    $rules = $acl.GetAccessRules($true,$true,[Security.Principal.SecurityIdentifier])
    $readMask = [int64][Security.AccessControl.FileSystemRights]::ReadAndExecute -bor [int64][Security.AccessControl.FileSystemRights]::Synchronize
    $modifyMask = [int64][Security.AccessControl.FileSystemRights]::Modify -bor [int64][Security.AccessControl.FileSystemRights]::Synchronize
    foreach ($r in $rules) {
        $sid = $r.IdentityReference.Value
        if ($r.AccessControlType -ne 'Allow') { throw 'Unexpected ACL rule' }
        if ($sid -in @($AdminSid.Value,$SystemSid.Value)) { continue }
        $mask = if ($sid -eq $ServiceSid.Value) { if ($WritableService) { $modifyMask } else { $readMask } }
                elseif ($PublicRead -and $sid -eq $UsersSid.Value) { $readMask }
                else { throw 'Unexpected ACL principal' }
        if (([int64]$r.FileSystemRights -band (-bnot $mask)) -ne 0) { throw 'Unexpected write or administrative permission' }
    }
}
function Ensure-Root([string]$Path,[bool]$WritableService,[bool]$PublicRead) {
    if (Test-Path -LiteralPath $Path) {
        Assert-Directory $Path
        Assert-Acl $Path $WritableService $PublicRead $true
    } else {
        [IO.Directory]::CreateDirectory($Path,(New-DirectoryAcl $WritableService $PublicRead)) | Out-Null
        Assert-Acl $Path $WritableService $PublicRead $true
    }
}
function Assert-Tree([string]$Path,[bool]$WritableService,[bool]$PublicRead,[bool]$SkipData=$false) {
    foreach ($item in @(Get-ChildItem -LiteralPath $Path -Force)) {
        if ($SkipData -and $item.FullName -eq $Data) { continue }
        Assert-Acl $item.FullName $WritableService $PublicRead
        if ($item.PSIsContainer) { Assert-Tree $item.FullName $WritableService $PublicRead }
    }
}
function Sc-Run([string[]]$Arguments) {
    & $Sc @Arguments | Out-Null
    if ($LASTEXITCODE -ne 0) { throw ('SCM command failed: '+$Arguments[0]) }
}
function Find-Service {
    $s = Get-CimInstance Win32_Service -Filter "Name='$Name'"
    if ($null -ne $s) {
        if ($s.PathName -ne $BinPath -or $s.StartName -notin @('NT AUTHORITY\LocalService','NT AUTHORITY\LOCAL SERVICE')) {
            throw 'Existing service is not this installation'
        }
    }
    return $s
}
function Stop-OwnedService {
    $s = Find-Service
    if ($null -eq $s) { return $false }
    $running = $s.State -eq 'Running'
    if ($s.State -notin @('Running','Stopped')) { throw 'Service is busy' }
    if ($running) {
        $controller = Get-Service -Name $Name
        $controller.Stop()
        $controller.WaitForStatus([ServiceProcess.ServiceControllerStatus]::Stopped,[TimeSpan]::FromSeconds(120))
    }
    return $running
}
try {
    Assert-Admin
    if ([IO.Path]::GetFullPath($InstallRoot) -ne $ExpectedInstall -or
        [IO.Path]::GetFullPath($DataRoot) -ne $ExpectedData) { throw 'Only fixed installation paths are supported' }
    Assert-Directory $env:ProgramFiles
    Assert-Directory $env:ProgramData
    switch ($Action) {
        'check' {
            Assert-Directory $ExpectedInstall
            Assert-Directory $ExpectedData
            Assert-Directory $Data
            Assert-Acl $ExpectedInstall $false $true $true
            Assert-Acl $ExpectedData $false $false $true
            Assert-Acl $Data $true $false $true
            Assert-Tree $ExpectedInstall $false $true
            Assert-Tree $ExpectedData $false $false $true
            if ($null -eq (Find-Service)) { throw 'Installed service not found' }
        }
        'prepare' {
            $existing = Find-Service
            # Reject unsafe pre-existing paths instead of claiming ownership.
            Ensure-Root $ExpectedInstall $false $true
            Ensure-Root $ExpectedData $false $false
            Ensure-Root $Data $true $false
            $running = Stop-OwnedService
            Assert-Tree $ExpectedInstall $false $true
            Assert-Tree $ExpectedData $false $false $true
            Assert-Tree $Data $true $false
            if (!$StateFile) { throw 'Missing upgrade state file' }
            [IO.File]::WriteAllText($StateFile, $(if ($running) {'running'} else {'stopped'}))
        }
        'install' {
            Assert-Directory $ExpectedInstall
            Assert-Directory $ExpectedData
            Assert-Acl $ExpectedInstall $false $true $true
            Assert-Acl $ExpectedData $false $false $true
            Assert-Acl $Data $true $false $true
            Assert-Tree $ExpectedInstall $false $true
            if (!(Test-Path -LiteralPath $ServiceExe -PathType Leaf)) { throw 'Service executable missing' }
            $s = Find-Service
            if ($null -eq $s) {
                # First installation must not start an uncommissioned gateway.
                $escapedBinPath = $BinPath.Replace('"','\"')
                Sc-Run @('create',$Name,'binPath=',$escapedBinPath,'start=','demand','obj=','NT AUTHORITY\LocalService')
                try {
                    $null = Find-Service
                    Sc-Run @('sidtype',$Name,'unrestricted')
                    Sc-Run @('failure',$Name,'reset=','86400','actions=','restart/5000/restart/15000/restart/60000')
                } catch {
                    Sc-Run @('delete',$Name)
                    throw
                }
            }
            if ($StateFile -and [IO.File]::ReadAllText($StateFile) -eq 'running') {
                if (!(Test-Path -LiteralPath $Profile -PathType Leaf) -or
                    !(Test-Path -LiteralPath (Join-Path $Data 'gateway-token.dpapi') -PathType Leaf)) {
                    throw 'Previous service cannot be restarted without its profile and credential'
                }
                Sc-Run @('start',$Name)
                (Get-Service -Name $Name).WaitForStatus([ServiceProcess.ServiceControllerStatus]::Running,[TimeSpan]::FromSeconds(60))
            }
        }
        'uninstall' {
            Assert-Directory $ExpectedInstall
            Assert-Acl $ExpectedInstall $false $true $true
            $s = Find-Service
            if ($null -ne $s) {
                $null = Stop-OwnedService
                Sc-Run @('delete',$Name)
            }
            # Deliberately do not remove profile, private keys, encrypted credential or queue.
        }
    }
    exit 0
} catch {
    $failure = 'ForgeOS lifecycle '+$Action+' failed: '+$_.Exception.Message+' | line '+$_.InvocationInfo.ScriptLineNumber+' | '+$_.FullyQualifiedErrorId
    if ($DiagnosticFile) {
        try { [IO.File]::WriteAllText($DiagnosticFile,$failure,[Text.Encoding]::ASCII) } catch {}
    }
    Write-Error -ErrorAction Continue $failure
    exit 1
}
