param(
  [Parameter(Mandatory=$true)][ValidateSet('Setup','Publish','Run','Poll')][string]$Phase,
  [Parameter(Mandatory=$true)][string]$Runtime,
  [Parameter(Mandatory=$true)][string]$Plan,
  [string]$Approve,
  [string]$OwnerProfile='gh-owner',
  [string]$RestrictedProfile='gh-codex',
  [string]$BaseSecrets,
  [string]$Certificate,
  [string]$CertificateSha256,
  [string]$CommandId
)
$ErrorActionPreference='Stop'
Set-StrictMode -Version Latest
$c=Get-Content -LiteralPath $Runtime -Raw | ConvertFrom-Json
$account=$c.infra.account_id; $region=$c.infra.region; $instance=$c.infra.instance_id
if ($region -ne 'ap-southeast-2' -or $account -notmatch '^\d{12}$' -or $instance -notmatch '^i-[0-9a-f]{17}$') { throw 'Invalid reviewed target' }
$owner=$c.bootstrap.operator_role_arn
$prefix="arn:aws:iam::${account}:role/gh-ecosystem-"
function Get-GhAwsExecutable {
  $application=Get-Command -Name aws -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
  if ($application) { return $application.Source }
  # make/Conda shells may inherit an old PATH after the per-user CLI install.
  foreach ($directory in @($env:LOCALAPPDATA,$env:ProgramFiles)) {
    if (-not $directory) { continue }
    $relative=if ($directory -eq $env:LOCALAPPDATA) { 'Programs\Amazon\AWSCLIV2\aws.exe' } else { 'Amazon\AWSCLIV2\aws.exe' }
    $candidate=Join-Path $directory $relative
    if (Test-Path -LiteralPath $candidate -PathType Leaf) { return $candidate }
  }
  throw 'AWS CLI executable not found in PATH or standard Windows install locations; no AWS request made'
}
function Invoke-GhAws([string[]]$Arguments,[string]$AwsProfile=$OwnerProfile,[switch]$AllowMissing) {
  # Application-only resolution bypasses case-insensitive function/alias collisions.
  $nativeAws=Get-GhAwsExecutable
  $previous=$ErrorActionPreference
  try { $ErrorActionPreference='Continue'; $output=& $nativeAws @Arguments --profile $AwsProfile --region $region --output json --no-cli-pager 2>&1; $code=$LASTEXITCODE }
  finally { $ErrorActionPreference=$previous }
  $text=($output | ForEach-Object { $_.ToString() }) -join "`n"
  if ($code -ne 0) {
    if ($AllowMissing -and $text -match '\((NoSuchEntity|InvalidDocument)\)') { return $null }
    throw 'AWS request failed; stop and inspect owner-side status'
  }
  if ($text) { return ($text | ConvertFrom-Json) }
}
function Gate([string]$Expected) { if ($Approve -ne $Expected) { throw "Explicit approval required: -Approve $Expected" } }
function SaveJson($Value,[string]$Path) { $Value | ConvertTo-Json -Depth 40 | Set-Content -LiteralPath $Path -Encoding UTF8 }
function ReadJson([string]$Name) { return (Get-Content -LiteralPath (Join-Path $Plan $Name) -Raw | ConvertFrom-Json) }
function ConvertTo-GhCanonicalJson($Value,[switch]$UnorderedArrays) {
  if ($null -eq $Value) { return 'null' }
  if ($Value -is [System.Collections.IDictionary]) {
    $pairs=@($Value.Keys | Sort-Object | ForEach-Object { ($_ | ConvertTo-Json -Compress)+':'+(ConvertTo-GhCanonicalJson $Value[$_] -UnorderedArrays:$UnorderedArrays) })
    return '{'+($pairs -join ',')+'}'
  }
  if ($Value -is [pscustomobject]) {
    $pairs=@($Value.PSObject.Properties | Sort-Object Name | ForEach-Object { ($_.Name | ConvertTo-Json -Compress)+':'+(ConvertTo-GhCanonicalJson $_.Value -UnorderedArrays:$UnorderedArrays) })
    return '{'+($pairs -join ',')+'}'
  }
  if ($Value -is [System.Collections.IEnumerable] -and $Value -isnot [string]) {
    $items=@($Value | ForEach-Object { ConvertTo-GhCanonicalJson $_ -UnorderedArrays:$UnorderedArrays })
    if ($UnorderedArrays) { $items=@($items | Sort-Object) }
    return '['+($items -join ',')+']'
  }
  return ($Value | ConvertTo-Json -Compress)
}
function Test-GhSame($Left,$Right,[switch]$Policy) {
  return (ConvertTo-GhCanonicalJson $Left -UnorderedArrays:$Policy) -ceq (ConvertTo-GhCanonicalJson $Right -UnorderedArrays:$Policy)
}
function AssertPrivate([string]$Path) {
  if (-not (Test-Path -LiteralPath $Path -PathType Leaf)) { throw 'Private base Secret file required' }
  $me=[System.Security.Principal.WindowsIdentity]::GetCurrent().Name
  $acl=Get-Acl -LiteralPath $Path
  foreach ($rule in $acl.Access) {
    if ($rule.AccessControlType -eq 'Allow' -and $rule.IdentityReference.Value -notin @($me,'NT AUTHORITY\SYSTEM','BUILTIN\Administrators')) { throw 'Base Secret ACL permits another identity; owner must secure it first' }
  }
}
if ($Phase -in @('Setup','Publish')) {
  $identity=Invoke-GhAws -Arguments @('sts','get-caller-identity')
  if ($identity.Account -ne $account -or $identity.Arn -notlike "arn:aws:sts::${account}:assumed-role/$($owner.Split('/')[-1])/*") { throw 'Owner identity mismatch' }
}
if ($Phase -in @('Run','Poll')) {
  if ($RestrictedProfile -eq $OwnerProfile) { throw 'Owner profile cannot be used for restricted execution' }
  $identity=Invoke-GhAws -Arguments @('sts','get-caller-identity') -AwsProfile $RestrictedProfile
  if ($identity.Account -ne $account -or $identity.Arn -notlike "arn:aws:sts::${account}:assumed-role/gh-ecosystem-codex-deploy/*") { throw 'Restricted deployment identity mismatch' }
}
if ($Phase -eq 'Setup') {
  Gate 'CREATE_RESTRICTED_IDENTITY'
  $backup=Join-Path $Plan ('owner-backup-'+[guid]::NewGuid().ToString())
  New-Item -ItemType Directory -Path $backup | Out-Null
  $found=Invoke-GhAws -Arguments @('ec2','describe-instances','--instance-ids',$instance)
  if ($found.Reservations.Count -ne 1 -or $found.Reservations[0].Instances[0].State.Name -ne 'running') { throw 'Existing instance must be running' }
  $profileName=$found.Reservations[0].Instances[0].IamInstanceProfile.Arn.Split('/')[-1]
  $profile=Invoke-GhAws -Arguments @('iam','get-instance-profile','--instance-profile-name',$profileName)
  if ($profile.InstanceProfile.Roles.Count -ne 1) { throw 'Unexpected instance profile' }
  $hostRole=$profile.InstanceProfile.Roles[0].RoleName
  $attached=Invoke-GhAws -Arguments @('iam','list-attached-role-policies','--role-name',$hostRole)
  if ('arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore' -notin $attached.AttachedPolicies.PolicyArn) { throw 'SSM managed policy missing; stop' }
  SaveJson (Invoke-GhAws -Arguments @('iam','get-role-policy','--role-name',$hostRole,'--policy-name','bucket-access')) (Join-Path $backup 'instance-bucket-access.json')
  $names=@('ingest','main-writer','demo-writer','trino-base','main-reader','demo-reader')
  $trustUpdates=@()
  foreach ($n in $names) {
    $live=Invoke-GhAws -Arguments @('iam','get-role','--role-name',"gh-ecosystem-$n")
    SaveJson $live (Join-Path $backup ($n+'-role.json'))
    $desired=ReadJson ($n+'-trust.json')
    $expected=if ($n -in @('main-reader','demo-reader')) { $prefix+'trino-base' } else { $owner }
    $initial=@{Version='2012-10-17';Statement=@(@{Effect='Allow';Principal=@{AWS=$expected};Action='sts:AssumeRole'})}
    if (Test-GhSame $live.Role.AssumeRolePolicyDocument $desired -Policy) { continue }
    if (-not (Test-GhSame $live.Role.AssumeRolePolicyDocument $initial -Policy)) { throw "Unexpected live trust for $n; preserve it and review manually" }
    $trustUpdates+= $n
  }
  # Read and validate every existing object before any mutation. Resume only exact reviewed state.
  $deployment=Invoke-GhAws -Arguments @('iam','get-role','--role-name','gh-ecosystem-codex-deploy') -AllowMissing
  if ($deployment) {
    SaveJson $deployment (Join-Path $backup 'deployment-role.json')
    if ($deployment.Role.MaxSessionDuration -ne 3600 -or ($deployment.Role.PSObject.Properties.Name -contains 'PermissionsBoundary') -or -not (Test-GhSame $deployment.Role.AssumeRolePolicyDocument (ReadJson 'deployment-trust.json') -Policy)) { throw 'Existing deployment role differs from reviewed plan; not overwritten' }
    $managed=Invoke-GhAws -Arguments @('iam','list-attached-role-policies','--role-name','gh-ecosystem-codex-deploy')
    $inline=Invoke-GhAws -Arguments @('iam','list-role-policies','--role-name','gh-ecosystem-codex-deploy')
    if (@($managed.AttachedPolicies).Count -ne 0 -or @($inline.PolicyNames | Where-Object { $_ -ne 'restricted-deployment' }).Count -ne 0) { throw 'Unexpected policies on existing deployment role' }
    $deploymentPolicy=Invoke-GhAws -Arguments @('iam','get-role-policy','--role-name','gh-ecosystem-codex-deploy','--policy-name','restricted-deployment') -AllowMissing
    if ($deploymentPolicy -and -not (Test-GhSame $deploymentPolicy.PolicyDocument (ReadJson 'deployment-policy.json') -Policy)) { throw 'Existing deployment policy differs; not overwritten' }
  } else { $deploymentPolicy=$null }
  $deliveryPolicy=Invoke-GhAws -Arguments @('iam','get-role-policy','--role-name',$hostRole,'--policy-name','encrypted-workload-delivery') -AllowMissing
  if ($deliveryPolicy -and -not (Test-GhSame $deliveryPolicy.PolicyDocument (ReadJson 'host-delivery-policy.json') -Policy)) { throw 'Existing delivery policy differs; not overwritten' }
  $document=Invoke-GhAws -Arguments @('ssm','get-document','--name','gh-reviewed-bootstrap','--document-version','1','--document-format','JSON') -AllowMissing
  if ($document -and -not (Test-GhSame ($document.Content | ConvertFrom-Json) (ReadJson 'ssm-document.json'))) { throw 'Existing SSM document differs; not overwritten' }
  if (-not $deployment) { Invoke-GhAws -Arguments @('iam','create-role','--role-name','gh-ecosystem-codex-deploy','--max-session-duration','3600','--assume-role-policy-document',('file://'+(Join-Path $Plan 'deployment-trust.json'))) | Out-Null }
  if (-not $deploymentPolicy) { Invoke-GhAws -Arguments @('iam','put-role-policy','--role-name','gh-ecosystem-codex-deploy','--policy-name','restricted-deployment','--policy-document',('file://'+(Join-Path $Plan 'deployment-policy.json'))) | Out-Null }
  foreach ($n in $trustUpdates) { Invoke-GhAws -Arguments @('iam','update-assume-role-policy','--role-name',"gh-ecosystem-$n",'--policy-document',('file://'+(Join-Path $Plan ($n+'-trust.json')))) | Out-Null }
  if (-not $deliveryPolicy) { Invoke-GhAws -Arguments @('iam','put-role-policy','--role-name',$hostRole,'--policy-name','encrypted-workload-delivery','--policy-document',('file://'+(Join-Path $Plan 'host-delivery-policy.json'))) | Out-Null }
  if (-not $document) { Invoke-GhAws -Arguments @('ssm','create-document','--name','gh-reviewed-bootstrap','--document-type','Command','--document-format','JSON','--content',('file://'+(Join-Path $Plan 'ssm-document.json'))) | Out-Null }
  Write-Output "Setup complete. Backups: $backup; instance role: $hostRole. No deployment executed."
}
if ($Phase -eq 'Publish') {
  Gate 'PUBLISH_ENCRYPTED_WORKLOADS'
  AssertPrivate $BaseSecrets
  if (-not (Get-Command openssl -ErrorAction SilentlyContinue)) { throw 'Owner OpenSSL is required; no automatic install' }
  if ($CertificateSha256 -notmatch '^[0-9a-fA-F]{64}$' -or (Get-FileHash -LiteralPath $Certificate -Algorithm SHA256).Hash -ne $CertificateSha256) { throw 'Recipient certificate fingerprint mismatch; compare the exact public certificate file with EC2 through owner SSM' }
  $secret=Get-Content -LiteralPath $BaseSecrets -Raw | ConvertFrom-Json
  foreach ($n in @('main-writer','demo-writer','trino-base','ingest')) {
    $session=Invoke-GhAws -Arguments @('sts','assume-role','--role-arn',($prefix+$n),'--role-session-name',('workload-'+$n),'--duration-seconds','3600')
    $cred=$session.Credentials
    if (-not $cred.SessionToken) { throw 'Temporary workload session missing' }
    if ($n -eq 'ingest') {
      $ingest=@{AWS_ACCESS_KEY_ID=$cred.AccessKeyId;AWS_SECRET_ACCESS_KEY=$cred.SecretAccessKey;AWS_SESSION_TOKEN=$cred.SessionToken;Expiration=$cred.Expiration}
    } else {
      $name=if ($n -eq 'trino-base') { 'gh-trino-credentials' } elseif ($n -eq 'main-writer') { 'gh-main-s3-writer' } else { 'gh-demo-s3-writer' }
      $item=@($secret.items | Where-Object {$_.metadata.name -eq $name})
      if ($item.Count -ne 1) { throw 'Expected workload Secret missing/duplicate' }
      $item[0].stringData.AWS_ACCESS_KEY_ID=$cred.AccessKeyId
      $item[0].stringData.AWS_SECRET_ACCESS_KEY=$cred.SecretAccessKey
      $item[0].stringData.AWS_SESSION_TOKEN=$cred.SessionToken
      $item[0].metadata.annotations.'gh-ecosystem/expires-at'=$cred.Expiration
    }
  }
  $plain=@{secrets=$secret;ingest=$ingest} | ConvertTo-Json -Depth 40 -Compress
  $cipher=Join-Path ([IO.Path]::GetTempPath()) ('gh-workload-'+[guid]::NewGuid().ToString()+'.cms')
  try {
    $psi=New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName=(Get-Command openssl).Source
    $psi.Arguments='cms -encrypt -binary -aes-256-cbc -outform DER -out "'+$cipher+'" "'+(Resolve-Path -LiteralPath $Certificate).Path+'"'
    $psi.UseShellExecute=$false;$psi.RedirectStandardInput=$true;$psi.RedirectStandardError=$true;$psi.RedirectStandardOutput=$true
    $process=[Diagnostics.Process]::Start($psi)
    # Windows PowerShell 5.1 lacks ProcessStartInfo.StandardInputEncoding.
    # Send BOM-free UTF-8 bytes without using the default stdin text encoding.
    $payloadBytes=[Text.Encoding]::UTF8.GetBytes($plain)
    $inputStream=$process.StandardInput.BaseStream
    try { $inputStream.Write($payloadBytes,0,$payloadBytes.Length) }
    finally {
      $inputStream.Dispose()
      [Array]::Clear($payloadBytes,0,$payloadBytes.Length)
    }
    $null=$process.StandardError.ReadToEnd();$process.WaitForExit()
    if ($process.ExitCode -ne 0) { throw 'Workload encryption failed; no plaintext diagnostics emitted' }
    Invoke-GhAws -Arguments @('s3api','put-object','--bucket',$c.infra.bucket_name,'--key','deployment/credentials/workloads.cms','--body',$cipher) | Out-Null
  } finally {
    if (Test-Path -LiteralPath $cipher) { Remove-Item -LiteralPath $cipher }
    $plain=$null;$secret=$null;$cred=$null;$session=$null;$ingest=$null
  }
  Write-Output 'Encrypted bundle published. No plaintext sent through SSM or written to a temporary file.'
}
if ($Phase -eq 'Run') {
  Gate 'BOOTSTRAP_AND_ONE_HOUR_SMOKE'
  $r=Invoke-GhAws -Arguments @('ssm','send-command','--document-name','gh-reviewed-bootstrap','--document-version','1','--instance-ids',$instance,'--timeout-seconds','600') -AwsProfile $RestrictedProfile
  Write-Output $r.Command.CommandId
}
if ($Phase -eq 'Poll') {
  if ($CommandId -notmatch '^[0-9a-fA-F-]{36}$') { throw 'Exact returned command ID required' }
  $r=Invoke-GhAws -Arguments @('ssm','get-command-invocation','--command-id',$CommandId,'--instance-id',$instance) -AwsProfile $RestrictedProfile
  # Never print raw stdout/stderr. Only fixed result statuses from the pinned runner are returned.
  if ($r.DocumentName -ne 'gh-reviewed-bootstrap' -or $r.InstanceId -ne $instance) { throw 'Invocation identity mismatch' }
  Write-Output ('Command status: '+$r.Status)
  foreach ($line in ($r.StandardOutputContent -split "`n")) {
    try { $entry=$line | ConvertFrom-Json } catch { continue }
    if ($entry.status -in @('success','failed') -and ($entry.PSObject.Properties.Name -contains 'phase') -and $entry.phase -in @('bootstrap','one_hour','serving')) { Write-Output ($entry.phase+': '+$entry.status) }
  }
}
