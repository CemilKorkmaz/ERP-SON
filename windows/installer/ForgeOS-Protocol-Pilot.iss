[Setup]
AppId=ForgeOS.Protocol.Pilot
AppName=ForgeOS Gateway Protokol Pilotu
AppVersion=1.0.0-pilot.4
DefaultDirName={localappdata}\Programs\ForgeOS Protocol Pilot
DisableDirPage=yes
DisableProgramGroupPage=yes
UsePreviousAppDir=no
PrivilegesRequired=lowest
Uninstallable=not WizardSilent
CloseApplications=no
RestartApplications=no
OutputDir=..\..\dist
OutputBaseFilename=ForgeOS-Protocol-Pilot-Setup
Compression=lzma2/fast
WizardStyle=modern

[Tasks]
Name: "autopilot"; Description: "Windows oturumu açıldığında simülatörü ve Gateway'i başlat"; Check: StartupAvailable

[Files]
Source: "..\..\dist\ForgeOS-Pilot\*"; DestDir: "{app}\Pilot"; Flags: recursesubdirs ignoreversion
Source: "..\..\dist\ForgeOS-Gateway\*"; DestDir: "{app}"; Flags: recursesubdirs ignoreversion

[Icons]
Name: "{userprograms}\ForgeOS Güncelleme Raporu"; Filename: "{sys}\notepad.exe"; Parameters: """{app}\Gateway-Updates.txt"""; Check: not WizardSilent
Name: "{userprograms}\ForgeOS Protokol Pilotu"; Filename: "{app}\Pilot\ForgeOS-Pilot.exe"; Parameters: "{code:Protocol}"; Check: not WizardSilent
Name: "{userstartup}\ForgeOS Yerel Pilot"; Filename: "{app}\Pilot\ForgeOS-Pilot.exe"; Parameters: "{code:Protocol}"; Tasks: autopilot; Check: not WizardSilent

[Code]
var
  Page: TInputOptionWizardPage;

function StartupAvailable: Boolean;
begin
  Result := not WizardSilent and not FileExists(ExpandConstant('{userstartup}\ForgeOS Bulut Pilotu.lnk'));
end;

procedure InitializeWizard;
var
  Choice: String;
begin
  Page := CreateInputOptionPage(wpWelcome, 'Bağlantı protokolü', 'Yerel simülatörü seçin',
    'Yalnızca 127.0.0.1 kullanılır. API portu 18000. Seçilen simülatör ve Gateway birlikte çalışır. Ölçümler bu bilgisayarda saklanır. Her protokolün kuyruğu ayrıdır.', True, False);
  Page.Add('OPC UA  (4840)');
  Page.Add('Modbus TCP  (15020)');
  Page.Add('Siemens S7  (11102)');
  Choice := Lowercase(ExpandConstant('{param:PROTOCOL|opcua}'));
  if Choice = 'opcua' then Page.SelectedValueIndex := 0
  else if Choice = 'modbus_tcp' then Page.SelectedValueIndex := 1
  else if Choice = 's7' then Page.SelectedValueIndex := 2
  else RaiseException('Geçersiz protokol');
end;

function Protocol(Param: String): String;
begin
  case Page.SelectedValueIndex of
    0: Result := 'opcua';
    1: Result := 'modbus_tcp';
    2: Result := 's7';
  else RaiseException('Protokol seçin');
  end;
end;

procedure CurStepChanged(Step: TSetupStep);
var
  Profile, Args: String;
  Code: Integer;
begin
  if Step <> ssPostInstall then Exit;
  if not FileExists(ExpandConstant('{app}\Gateway-Updates.txt')) then
    SaveStringToFile(ExpandConstant('{app}\Gateway-Updates.txt'), 'ForgeOS Gateway - Update log' + #13#10, False);
  if not WizardSilent and not WizardIsTaskSelected('autopilot') then
    DeleteFile(ExpandConstant('{userstartup}\ForgeOS Yerel Pilot.lnk'));
  Profile := ExpandConstant('{app}\profiles\') + Protocol('') + '\config.json';
  if FileExists(Profile) then Args := 'check-config'
  else Args := 'init-demo --api-port 18000 --protocol ' + Protocol('');
  if not Exec(ExpandConstant('{app}\ForgeOS-Gateway.exe'), Args + ' --config "' + Profile + '"',
      ExpandConstant('{app}'), SW_HIDE, ewWaitUntilTerminated, Code) or (Code <> 0) then
    RaiseException('Profil oluşturulamadı veya doğrulanamadı.');
end;
