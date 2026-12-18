; ForgeOS Gateway machine-wide installer. Build only from tested portable package.
#define ProductName "ForgeOS Gateway"
#define ProductVersion "1.0.0-pilot.1"

[Setup]
AppId={{AE4ED252-E39E-4CD2-892C-6F96E17BB420}
AppName={#ProductName}
AppVersion={#ProductVersion}
AppPublisher=ForgeOS
DefaultDirName={autopf}\ForgeOS Gateway
DefaultGroupName=ForgeOS Gateway
DisableDirPage=yes
DisableProgramGroupPage=yes
UsePreviousAppDir=no
PrivilegesRequired=admin
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
OutputDir=..\..\dist\installer
OutputBaseFilename=ForgeOS-Gateway-Setup
Compression=lzma2
SolidCompression=yes
WizardStyle=modern
CloseApplications=yes
RestartApplications=no
UninstallDisplayIcon={app}\UI\ForgeOS-Gateway-UI.exe
SetupLogging=yes

[Languages]
Name: "turkish"; MessagesFile: "compiler:Languages\Turkish.isl"

[Tasks]
Name: "desktopicon"; Description: "Masaüstü kısayolu oluştur"; Flags: unchecked

[Files]
Source: "..\..\dist\ForgeOS-Gateway\*"; DestDir: "{app}"; Flags: ignoreversion recursesubdirs createallsubdirs
Source: "manage-install.ps1"; Flags: dontcopy
Source: "manage-install.ps1"; DestDir: "{app}"; Flags: ignoreversion

[Icons]
Name: "{group}\ForgeOS Gateway (Üretim Servisi)"; Filename: "{app}\Admin\ForgeOS-Gateway-Admin.exe"
Name: "{group}\ForgeOS Gateway (Simülasyon)"; Filename: "{app}\UI\ForgeOS-Gateway-UI.exe"
Name: "{group}\Kurulum ve yapılandırma notları"; Filename: "{app}\README.txt"
Name: "{group}\Kaldır"; Filename: "{uninstallexe}"
Name: "{commondesktop}\ForgeOS Gateway"; Filename: "{app}\Admin\ForgeOS-Gateway-Admin.exe"; Tasks: desktopicon

[Code]
function RunLifecycle(const Phase, ScriptPath, StatePath: String): Boolean;
var
  Params, DiagnosticPath: String;
  Diagnostic: AnsiString;
  ExitCode: Integer;
begin
  Params := '-NoLogo -NoProfile -NonInteractive -ExecutionPolicy Bypass -File "' +
    ScriptPath + '" -Action ' + Phase +
    ' -InstallRoot "' + ExpandConstant('{app}') +
    '" -DataRoot "' + ExpandConstant('{commonappdata}\ForgeOSGateway') + '"';
  if StatePath <> '' then
    Params := Params + ' -StateFile "' + StatePath + '"';
  DiagnosticPath := ExpandConstant('{tmp}\forgeos-lifecycle-error.txt');
  DeleteFile(DiagnosticPath);
  Params := Params + ' -DiagnosticFile "' + DiagnosticPath + '"';
  ExitCode := -1;
  Result := Exec(ExpandConstant('{sys}\WindowsPowerShell\v1.0\powershell.exe'),
    Params, '', SW_HIDE, ewWaitUntilTerminated, ExitCode);
  Result := Result and (ExitCode = 0);
  Log('ForgeOS lifecycle ' + Phase + ': ' + IntToStr(ExitCode));
  if not Result then
    if LoadStringFromFile(DiagnosticPath, Diagnostic) then
      Log('ForgeOS diagnostic: ' + String(Diagnostic));
end;

function PrepareToInstall(var NeedsRestart: Boolean): String;
begin
  Result := '';
  if CompareText(ExpandConstant('{app}'), ExpandConstant('{autopf}\ForgeOS Gateway')) <> 0 then
  begin
    Result := 'Yalnızca varsayılan güvenli kurulum klasörü desteklenir.';
    exit;
  end;
  ExtractTemporaryFile('manage-install.ps1');
  if not RunLifecycle('prepare', ExpandConstant('{tmp}\manage-install.ps1'),
      ExpandConstant('{tmp}\forgeos-upgrade-state.txt')) then
    Result := 'Güvenli kurulum hazırlığı başarısız. Dosya izinlerini ve servis durumunu kontrol edin.';
end;

procedure CurStepChanged(CurStep: TSetupStep);
begin
  if CurStep = ssPostInstall then
    if not RunLifecycle('install', ExpandConstant('{app}\manage-install.ps1'),
        ExpandConstant('{tmp}\forgeos-upgrade-state.txt')) then
      RaiseException('ForgeOS servis kurulumu tamamlanamadı.');
end;

procedure CurUninstallStepChanged(CurUninstallStep: TUninstallStep);
begin
  if CurUninstallStep = usUninstall then
    if not RunLifecycle('uninstall', ExpandConstant('{app}\manage-install.ps1'), '') then
      RaiseException('ForgeOS servisi güvenli şekilde kaldırılamadı.');
end;
