param([string]$TaskName)

$ErrorActionPreference = 'Stop'
[Console]::InputEncoding = [Text.UTF8Encoding]::new($false)
[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)
Add-Type -AssemblyName UIAutomationClient, UIAutomationTypes
$eventSource = @'
using System;
using System.Collections.Generic;
using System.IO;
using System.Management;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Windows.Automation;
using Microsoft.Win32;

public static class TransferEvents {
    private static AutomationElement observed;
    private static FileSystemWatcher watcher;
    private static FileSystemWatcher controls;
    private static ManagementEventWatcher volumes;
    private static long lastUi;
    private static volatile int clientPid;
    private static WinEventProc callback = OnClientEvent;
    private delegate void WinEventProc(IntPtr hook, uint eventId, IntPtr hwnd, int obj, int child, uint thread, uint time);
    [DllImport("user32")] private static extern IntPtr SetWinEventHook(uint min, uint max, IntPtr dll,
        WinEventProc proc, uint process, uint thread, uint flags);
    [DllImport("user32")] private static extern uint GetWindowThreadProcessId(IntPtr hwnd, out uint pid);
    private static void OnClientEvent(IntPtr hook, uint eventId, IntPtr hwnd, int obj, int child, uint thread, uint time) {
        uint pid;
        GetWindowThreadProcessId(hwnd, out pid);
        if (pid == (uint)clientPid && pid != 0) Ui();
    }
    private static readonly StructureChangedEventHandler structure = (s,e) => Ui();
    private static readonly AutomationPropertyChangedEventHandler property = (s,e) => Ui();
    private static readonly System.Threading.Timer pendingUi =
        new System.Threading.Timer(_ => Emit("ui"), null, Timeout.Infinite, Timeout.Infinite);

    private static void Emit(string name) {
        Console.WriteLine("{\"event\":\"" + name + "\"}");
    }

    private static void Ui() {
        long now = DateTime.UtcNow.Ticks;
        long before = Interlocked.Read(ref lastUi);
        if (now - before >= TimeSpan.TicksPerMillisecond * 150 &&
            Interlocked.CompareExchange(ref lastUi, now, before) == before) Emit("ui");
        else pendingUi.Change(150, Timeout.Infinite);
    }

    public static void Initialize() {
        var signals = new Thread(() => {
            SetWinEventHook(0x8000, 0x8018, IntPtr.Zero, callback, 0, 0, 0x0002);
            System.Windows.Forms.Application.Run();
        });
        signals.IsBackground = true;
        signals.SetApartmentState(ApartmentState.STA);
        signals.Start();
        SystemEvents.SessionSwitch += (s,e) => Emit("session");
        SystemEvents.PowerModeChanged += (s,e) => Emit("session");
        SystemEvents.DisplaySettingsChanged += (s,e) => Emit("session");
        try {
            Automation.AddAutomationEventHandler(WindowPattern.WindowOpenedEvent, AutomationElement.RootElement,
                TreeScope.Children, (s,e) => {
                    Ui();
                    try {
                        var opened = s as AutomationElement;
                        if (opened != null && System.Diagnostics.Process.GetProcessById(opened.Current.ProcessId)
                            .ProcessName.Replace("_", "").StartsWith("quarkclouddrive", StringComparison.OrdinalIgnoreCase))
                            Emit("client-window");
                    } catch (ArgumentException) { }
                      catch (ElementNotAvailableException) { }
                });
            Automation.AddAutomationPropertyChangedEventHandler(AutomationElement.RootElement, TreeScope.Children,
                property, AutomationElement.NameProperty);
        } catch (UnauthorizedAccessException) { }
        try {
            volumes = new ManagementEventWatcher(new WqlEventQuery("SELECT * FROM Win32_VolumeChangeEvent"));
            volumes.EventArrived += (s,e) => Emit("volume");
            volumes.Start();
        } catch (ManagementException) { }
          catch (UnauthorizedAccessException) { }
    }

    public static void Observe(AutomationElement root) {
        clientPid = root == null ? 0 : root.Current.ProcessId;
        if (observed != null && root != null && Automation.Compare(observed, root)) return;
        if (observed != null) {
            Automation.RemoveStructureChangedEventHandler(observed, structure);
            Automation.RemoveAutomationPropertyChangedEventHandler(observed, property);
        }
        observed = root;
        if (root == null) return;
        Automation.AddStructureChangedEventHandler(root, TreeScope.Subtree, structure);
        Automation.AddAutomationPropertyChangedEventHandler(root, TreeScope.Subtree, property,
            AutomationElement.NameProperty, AutomationElement.ItemStatusProperty,
            AutomationElement.IsEnabledProperty, AutomationElement.IsOffscreenProperty,
            ValuePattern.ValueProperty, RangeValuePattern.ValueProperty);
    }

    public static void Watch(string path, bool state) {
        var old = state ? controls : watcher;
        if (old != null) old.Dispose();
        var next = String.IsNullOrEmpty(path) ? null : new FileSystemWatcher(path);
        if (state) controls = next; else watcher = next;
        if (next == null) return;
        if (state) next.Filter = "worker.wake";
        string name = state ? "control" : "file";
        next.NotifyFilter = NotifyFilters.FileName | NotifyFilters.Size | NotifyFilters.LastWrite;
        next.Created += (s,e) => Emit(name);
        next.Changed += (s,e) => Emit(name);
        next.Deleted += (s,e) => Emit(name);
        next.Renamed += (s,e) => Emit(name);
        next.Error += (s,e) => Emit(name);
        next.EnableRaisingEvents = true;
    }

    [DllImport("user32", SetLastError=true)]
    private static extern IntPtr OpenInputDesktop(uint flags, bool inherit, uint desired);
    [DllImport("user32")]
    private static extern bool CloseDesktop(IntPtr desktop);
    [DllImport("user32", CharSet=CharSet.Unicode)]
    private static extern bool GetUserObjectInformation(IntPtr obj, int index, StringBuilder data,
                                                       int length, out int needed);
    public static bool DesktopReady() {
        IntPtr desktop = OpenInputDesktop(0, false, 1);
        if (desktop == IntPtr.Zero) return false;
        try {
            var name = new StringBuilder(128);
            int needed;
            return GetUserObjectInformation(desktop, 2, name, name.Capacity * 2, out needed)
                && name.ToString().Equals("Default", StringComparison.OrdinalIgnoreCase);
        } finally { CloseDesktop(desktop); }
    }
}
'@
Add-Type -AssemblyName Accessibility
$legacySource = [IO.File]::ReadAllText((Join-Path $PSScriptRoot 'msaa.cs'))
Add-Type -ReferencedAssemblies UIAutomationClient,UIAutomationTypes,WindowsBase,System.Windows.Forms,System.Management,Accessibility,System -TypeDefinition ($eventSource + "`n" + $legacySource)

$scope = [System.Windows.Automation.TreeScope]
$element = [System.Windows.Automation.AutomationElement]
$condition = [System.Windows.Automation.Condition]
$script:clientWindowHandle = 0
[TransferEvents]::Initialize()

function Find-Window($request) {
    $processIds = @((Get-Process -Name @($request.processes) -ErrorAction SilentlyContinue).Id)
    $found = @($element::RootElement.FindAll($scope::Children, $condition::TrueCondition) |
        Where-Object { $_.Current.ProcessId -in $processIds -and $_.Current.Name -match $request.window })
    if ($found.Count -gt 1) { throw 'CLIENT_WINDOW_AMBIGUOUS' }
    if ($found.Count -eq 1) {
        $script:clientWindowHandle = $found[0].Current.NativeWindowHandle
        return $found[0]
    }
    if ($script:clientWindowHandle) {
        try {
            $candidate = $element::FromHandle([IntPtr]$script:clientWindowHandle)
            if ($candidate.Current.ProcessId -in $processIds -and $candidate.Current.ClassName -eq 'Chrome_WidgetWin_1') {
                return $candidate
            }
        } catch {}
        $script:clientWindowHandle = 0
    }
    return $null
}

function Find-Control($parent, $query) {
    $nameProperty = $element::NameProperty
    $search = $condition::TrueCondition
    if ($query.name) {
        $search = New-Object System.Windows.Automation.PropertyCondition($nameProperty, [string]$query.name)
    } elseif ($query.id) {
        $search = New-Object System.Windows.Automation.PropertyCondition($element::AutomationIdProperty, [string]$query.id)
    }
    @($parent.FindAll($scope::Descendants, $search) | Where-Object {
        $info = $_.Current
        ($query.offscreen -or -not $info.IsOffscreen) -and
        (-not $query.id -or $info.AutomationId -eq $query.id) -and
        (-not $query.regex -or $info.Name -match $query.regex) -and
        (-not $query.type -or $info.ControlType.ProgrammaticName -in @($query.type | ForEach-Object {"ControlType.$_"}))
    })
}

function Describe($node) {
    $info = $node.Current
    @{
        name=$info.Name; id=$info.AutomationId; type=$info.ControlType.ProgrammaticName
        status=$info.ItemStatus; enabled=$info.IsEnabled
    }
}

function Legacy-Find($root, $filter) {
    if ($filter.id) { return @() }
    $matches = @([TransferMsaa]::Find($root, [string]$filter.name, [string]$filter.regex, [string[]]@($filter.type | Where-Object {$_}),
        [bool]$filter.offscreen, [bool]$filter.compact, [bool]$filter.fileBadge))
    if ($filter.location) {
        $matches = @($matches | Where-Object { $_.HasLocation([string]$filter.location) })
    }
    $matches
}

function Legacy-Handle($request, $window) {
    $parent = [TransferMsaa]::Root($window.Current.NativeWindowHandle)
    foreach ($selector in $request.parents) {
        $containers = @(Legacy-Find $parent $selector)
        if ($containers.Count -ne 1) { throw 'CLIENT_CONTAINER_UNAVAILABLE' }
        $parent = $containers[0]
    }
    $matches = @(Legacy-Find $parent $request.selector)
    if ($request.op -eq 'find') {
        return @($matches | ForEach-Object {
            $status = if($request.selector.progress){$_.Progress()}else{($_.Value+' '+$_.Description).Trim()}
            @{name=$_.Name; id=''; type=$_.Type; status=$status; enabled=$_.Enabled}
        })
    }
    if ($request.op -eq 'invoke') {
        $matches = @($matches | Where-Object {$_.Enabled -and $_.Action})
        $direct = @($matches | Where-Object {$_.Type -ne 'Text'})
        if ($direct.Count -eq 1) {$matches = $direct}
    }
    if ($request.op -eq 'click') {
        $matches = @($matches | Where-Object {$_.Enabled})
    }
    if ($request.op -eq 'name-new-folder') {
        $matches = @($matches | Where-Object {$_.Enabled -and $_.Focused -and $_.Value -match '^\u65B0\u5EFA\u6587\u4EF6\u5939(?:-\d+)*$'})
    }
    if ($matches.Count -eq 0) { throw 'CLIENT_CONTROL_MISSING' }
    if ($matches.Count -ne 1) { throw 'CLIENT_CONTROL_AMBIGUOUS' }
    if ($request.op -eq 'fill') { $matches[0].Fill([string]$request.value) }
    elseif ($request.op -in @('click','right','open','scroll-files','scroll-files-back')) { $matches[0].PointerAction($window.Current.NativeWindowHandle,[string]$request.op) }
    elseif ($request.op -eq 'name-new-folder') {
        [TransferMsaa]::KeyboardAction($window.Current.NativeWindowHandle,'type-enter',[string]$request.value)
    }
    else { $matches[0].Invoke() }
    return $true
}

function Handle($request) {
    if ($request.op -eq 'watch') { [TransferEvents]::Watch($request.path, [bool]$request.state); return $true }
    if ($request.op -eq 'desktop') { return [TransferEvents]::DesktopReady() }
    if (-not [TransferEvents]::DesktopReady()) { throw 'DESKTOP_UNAVAILABLE' }
    if ($request.folder_picker) {
        $clientPids = @((Get-Process -Name @($request.processes) -ErrorAction SilentlyContinue).Id)
        $dialog = [TransferMsaa]::FolderPicker([int[]]$clientPids, $request.folder_picker[0], $request.folder_picker[1])
        if ($dialog -eq [IntPtr]::Zero) {
            if ($request.op -eq 'find') { return @() }
            throw 'CLIENT_CONTROL_MISSING'
        }
        $window = $element::FromHandle($dialog)
    } else {
        $window = Find-Window $request
    }
    if (-not $window) { throw 'CLIENT_WINDOW_MISSING' }
    if (-not $request.folder_picker) { [TransferEvents]::Observe($window) }
    if ($request.op -eq 'window') { return (Describe $window) }
    if ($request.op -in @('search','type','enter','escape','refresh')) {
        [TransferMsaa]::KeyboardAction($window.Current.NativeWindowHandle, $request.op, [string]$request.value)
        return $true
    }
    if ($request.legacy) { return (Legacy-Handle $request $window) }
    $parent = $window
    foreach ($selector in $request.parents) {
        $parents = @(Find-Control $parent $selector)
        if ($parents.Count -ne 1) { throw 'CLIENT_CONTAINER_UNAVAILABLE' }
        $parent = $parents[0]
    }
    $matches = @(Find-Control $parent $request.selector)
    if ($request.op -eq 'find') { return @($matches | ForEach-Object { Describe $_ }) }
    if ($matches.Count -eq 0) { throw 'CLIENT_CONTROL_MISSING' }
    if ($matches.Count -ne 1) { throw 'CLIENT_CONTROL_AMBIGUOUS' }
    $node = $matches[0]
    $pattern = $null
    if ($request.op -eq 'fill') {
        if (-not $node.TryGetCurrentPattern([System.Windows.Automation.ValuePattern]::Pattern, [ref]$pattern)) {
            throw 'CLIENT_CONTROL_UNSUPPORTED'
        }
        $pattern.SetValue([string]$request.value)
    } elseif ($node.TryGetCurrentPattern([System.Windows.Automation.InvokePattern]::Pattern, [ref]$pattern)) {
        $pattern.Invoke()
    } elseif ($node.TryGetCurrentPattern([System.Windows.Automation.SelectionItemPattern]::Pattern, [ref]$pattern)) {
        $pattern.Select()
    } else {
        throw 'CLIENT_CONTROL_UNSUPPORTED'
    }
    return $true
}

while ($null -ne ($line = [Console]::ReadLine())) {
    try {
        $request = ConvertFrom-Json -InputObject $line
        $response = @{ result = (Handle $request) }
    } catch {
        $message = $_.Exception.GetBaseException().Message
        if ($message -notmatch '^(?:CLIENT|DESKTOP)_[A-Z_]+$') { $message = 'CLIENT_UI_ERROR' }
        $response = @{ error = $message }
    }
    [Console]::WriteLine((ConvertTo-Json -InputObject $response -Compress -Depth 8))
}
