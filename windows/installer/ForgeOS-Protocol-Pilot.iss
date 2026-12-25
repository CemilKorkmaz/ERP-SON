[Setup]
AppId=ForgeOS.Protocol.Pilot
AppName=ForgeOS Gateway Protokol Pilotu
AppVersion=1.0.0-pilot.2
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

[Files]
Source: "..\..\dist\ForgeOS-Gateway\*"; DestDir: "{app}"; Flags: recursesubdirs ignoreversion

[Icons]
Name: "{userprograms}\ForgeOS Protokol Pilotu"; Filename: "{app}\ForgeOS-Gateway.exe"; Parameters: "run --config ""{app}\profiles\{code:Protocol}\config.json"""; Check: not WizardSilent

[Code]
var
  Page: TInputOptionWizardPage;

procedure InitializeWizard;
var
  Choice: String;
begin
  Page := CreateInputOptionPage(wpWelcome, 'Bağlantı protokolü', 'Yerel simülatörü seçin',
    'Yalnızca 127.0.0.1 kullanılır. API portu 18000. Kurulum Gateway başlatmaz. Her protokolün kuyruğu ayrıdır.', True, False);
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
  Profile := ExpandConstant('{app}\profiles\') + Protocol('') + '\config.json';
  if FileExists(Profile) then Args := 'check-config'
  else Args := 'init-demo --api-port 18000 --protocol ' + Protocol('');
  if not Exec(ExpandConstant('{app}\ForgeOS-Gateway.exe'), Args + ' --config "' + Profile + '"',
      ExpandConstant('{app}'), SW_HIDE, ewWaitUntilTerminated, Code) or (Code <> 0) then
    RaiseException('Profil oluşturulamadı veya doğrulanamadı.');
end;
