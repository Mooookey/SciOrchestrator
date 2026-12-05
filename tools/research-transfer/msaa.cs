public static class TransferMsaa {
    [DllImport("oleacc.dll")]
    private static extern int AccessibleObjectFromWindow(IntPtr window, uint objectId, ref Guid id,
        [MarshalAs(UnmanagedType.Interface)] out Accessibility.IAccessible result);
    [StructLayout(LayoutKind.Sequential)]
    private struct Point { public int X, Y; }
    [DllImport("user32")] private static extern bool GetCursorPos(out Point p);
    [DllImport("user32")] private static extern bool SetCursorPos(int x, int y);
    [DllImport("user32")] private static extern IntPtr WindowFromPoint(Point p);
    [DllImport("user32")] private static extern IntPtr GetAncestor(IntPtr h, uint flags);
    [DllImport("user32")] private static extern IntPtr GetForegroundWindow();
    [DllImport("user32")] private static extern bool SetForegroundWindow(IntPtr h);
    [DllImport("user32")] private static extern bool BringWindowToTop(IntPtr h);
    [DllImport("user32")] private static extern bool ShowWindow(IntPtr h, int state);
    [DllImport("user32")] private static extern bool IsIconic(IntPtr h);
    [DllImport("user32")] private static extern uint GetWindowThreadProcessId(IntPtr h, IntPtr pid);
    [DllImport("user32")] private static extern uint GetWindowThreadProcessId(IntPtr h, out uint pid);
    private delegate bool WindowVisitor(IntPtr handle, IntPtr state);
    [DllImport("user32")] private static extern bool EnumWindows(WindowVisitor visit, IntPtr state);
    [DllImport("user32")] private static extern bool EnumChildWindows(IntPtr window, WindowVisitor visit, IntPtr state);
    [DllImport("user32")] private static extern IntPtr GetWindow(IntPtr window, uint relation);
    [DllImport("user32")] private static extern bool IsWindowVisible(IntPtr window);
    [DllImport("user32")] private static extern int GetDlgCtrlID(IntPtr window);
    [DllImport("user32", CharSet = CharSet.Unicode)] private static extern int GetClassName(IntPtr window, StringBuilder value, int length);
    [DllImport("user32")] private static extern bool AttachThreadInput(uint current, uint foreground, bool attach);
    [DllImport("kernel32")] private static extern uint GetCurrentThreadId();
    [DllImport("user32")] private static extern IntPtr SetThreadDpiAwarenessContext(IntPtr context);
    [DllImport("user32")] private static extern void mouse_event(uint flags, uint x, uint y, uint data, UIntPtr extra);
    [DllImport("user32")] private static extern uint SendInput(uint count, Input[] input, int size);
    [StructLayout(LayoutKind.Sequential)]
    private struct Keyboard { public ushort Key, Scan; public uint Flags, Time; public UIntPtr Extra; }
    [StructLayout(LayoutKind.Sequential)]
    private struct Mouse { public int X, Y; public uint Data, Flags, Time; public UIntPtr Extra; }
    [StructLayout(LayoutKind.Explicit)]
    private struct InputData {
        [FieldOffset(0)] public Keyboard Key;
        [FieldOffset(0)] public Mouse Mouse;
    }
    [StructLayout(LayoutKind.Sequential)]
    private struct Input { public uint Kind; public InputData Data; }

    private static string WindowClass(IntPtr window) {
        var value = new StringBuilder(128);
        GetClassName(window, value, value.Capacity);
        return value.ToString();
    }

    public static IntPtr FolderPicker(int[] clientPids, int pathId, int confirmId) {
        var matches = new List<IntPtr>();
        EnumWindows((dialog, _) => {
            if (!IsWindowVisible(dialog) || WindowClass(dialog) != "#32770") return true;
            var owner = GetWindow(dialog, 4);
            uint pid;
            GetWindowThreadProcessId(owner, out pid);
            if (Array.IndexOf(clientPids, (int)pid) < 0 || WindowClass(owner) != "Chrome_WidgetWin_1") return true;
            bool path = false, confirm = false;
            EnumChildWindows(dialog, (control, context) => {
                if (!IsWindowVisible(control)) return true;
                int id = GetDlgCtrlID(control);
                if (id == pathId && WindowClass(control) == "Edit") path = true;
                if (id == confirmId && WindowClass(control) == "Button") confirm = true;
                return !(path && confirm);
            }, IntPtr.Zero);
            if (path && confirm) matches.Add(dialog);
            return matches.Count < 2;
        }, IntPtr.Zero);
        if (matches.Count > 1) throw new InvalidOperationException("CLIENT_CONTROL_AMBIGUOUS");
        return matches.Count == 1 ? matches[0] : IntPtr.Zero;
    }

    private static void Activate(IntPtr window) {
        uint current = GetCurrentThreadId();
        uint foreground = GetWindowThreadProcessId(GetForegroundWindow(), IntPtr.Zero);
        bool attached = foreground != 0 && foreground != current && AttachThreadInput(current, foreground, true);
        try {
            if (IsIconic(window)) ShowWindow(window, 9);
            BringWindowToTop(window);
            SetForegroundWindow(window);
        } finally {
            if (attached) AttachThreadInput(current, foreground, false);
        }
        if (GetForegroundWindow() != window)
            throw new InvalidOperationException("CLIENT_WINDOW_NOT_FOREGROUND");
    }

    private static Input Key(ushort key, ushort scan, uint flags) {
        return new Input { Kind = 1, Data = new InputData { Key = new Keyboard { Key=key, Scan=scan, Flags=flags } } };
    }

    private static void Keys(IntPtr window, List<Input> inputs) {
        if (GetForegroundWindow() != window)
            throw new InvalidOperationException("CLIENT_WINDOW_NOT_FOREGROUND");
        if (SendInput((uint)inputs.Count, inputs.ToArray(), Marshal.SizeOf(typeof(Input))) != inputs.Count)
            throw new InvalidOperationException("CLIENT_INPUT_UNAVAILABLE");
    }

    public static void KeyboardAction(int windowHandle, string action, string value) {
        var window = new IntPtr(windowHandle);
        Activate(window);
        var keys = new List<Input>();
        if (action == "search" || action == "type" || action == "type-enter" || action == "refresh") {
            ushort key = action == "search" ? (ushort)0x46 : action == "refresh" ? (ushort)0x52 : (ushort)0x41;
            keys.Add(Key(0x11,0,0));
            keys.Add(Key(key,0,0));
            keys.Add(Key(key,0,2));
            keys.Add(Key(0x11,0,2));
        }
        if (action == "type" || action == "type-enter") {
            foreach (char c in value) {
                keys.Add(Key(0,c,4));
                keys.Add(Key(0,c,6));
            }
        }
        if (action == "enter" || action == "type-enter" || action == "escape") {
            ushort key = action == "escape" ? (ushort)0x1b : (ushort)0x0d;
            keys.Add(Key(key,0,0));
            keys.Add(Key(key,0,2));
        }
        Keys(window, keys);
    }

    public sealed class Node {
        public readonly Accessibility.IAccessible Owner;
        public readonly int Id;
        public readonly Node Parent;
        public readonly Accessibility.IAccessible Element;

        public Node(Accessibility.IAccessible owner, int id, Node parent) {
            Owner = owner;
            Id = id;
            Parent = parent;
            Element = id == 0 ? owner : Read(() => owner.get_accChild(id)) as Accessibility.IAccessible;
        }

        public string Name { get { return Read(() => Owner.get_accName(Id)) as string ?? ""; } }
        public string Value { get { return Read(() => Owner.get_accValue(Id)) as string ?? ""; } }
        public string Description { get { return Read(() => Owner.get_accDescription(Id)) as string ?? ""; } }
        public string Action { get { return Read(() => Owner.get_accDefaultAction(Id)) as string ?? ""; } }
        public int State { get { return Number(Read(() => Owner.get_accState(Id))); } }
        public int Role { get { return Number(Read(() => Owner.get_accRole(Id))); } }
        public bool Visible { get { return (State & (0x8000 | 0x10000)) == 0; } }
        public bool Enabled { get { return (State & 1) == 0; } }
        public bool Focused { get { return (State & 4) != 0; } }

        public string Type {
            get {
                switch (Role) {
                    case 9: return "Window";
                    case 12: return "MenuItem";
                    case 15: return "Document";
                    case 16: return "Pane";
                    case 20: return "Group";
                    case 24: return "Table";
                    case 28: return "DataItem";
                    case 29: return "Cell";
                    case 34: return "List";
                    case 35: return "ListItem";
                    case 37: return "TabItem";
                    case 41: return "Text";
                    case 42: return "Edit";
                    case 43: return "Button";
                    case 44: return "CheckBox";
                    case 46: return "ComboBox";
                    case 48: return "ProgressBar";
                    default: return "Custom";
                }
            }
        }

        public IEnumerable<Node> Children() {
            if (Element == null) yield break;
            int count = Number(Read(() => Element.accChildCount));
            for (int i=1; i<=count; i++) yield return new Node(Element, i, this);
        }

        public void Invoke() { Owner.accDoDefaultAction(Id); }
        public void Fill(string value) { Owner.set_accValue(Id, value); }

        public bool HasLocation(string location) {
            string expected = Compact(location);
            for (Node row = Parent; row != null; row = row.Parent) {
                if (row.Type == "Table") return false;
                if (row.Type != "DataItem") continue;
                foreach (Node cell in row.Children()) {
                    if (cell.Type == "Cell" && Compact(cell.Name) == expected) return true;
                }
                return false;
            }
            return false;
        }

        public string Progress() {
            var cue = new System.Text.RegularExpressions.Regex(
                @"\d+(?:\.\d+)?\s*(?:%|[KMGT]i?B)|/s|\u6682\u505C|\u7EE7\u7EED|\u5931\u8D25|\u7B49\u5F85",
                System.Text.RegularExpressions.RegexOptions.IgnoreCase);
            Node holder = Parent;
            for (int level=0; level<3 && holder != null; level++, holder=holder.Parent) {
                var terms = new List<string>();
                foreach (Node node in holder.Children()) {
                    string text = (node.Name + " " + node.Value).Trim();
                    if (cue.IsMatch(text) && !terms.Contains(text)) terms.Add(text);
                    foreach (Node child in node.Children()) {
                        string label = (child.Name + " " + child.Value).Trim();
                        if (cue.IsMatch(label) && !terms.Contains(label)) terms.Add(label);
                    }
                }
                if (terms.Count>0) return String.Join(" ",terms);
            }
            return Description;
        }

        public void PointerAction(int windowHandle, string action) {
            var window = new IntPtr(windowHandle);
            var priorDpi = SetThreadDpiAwarenessContext(new IntPtr(-4));
            try { PointerActionAt(window, action); }
            finally { if (priorDpi != IntPtr.Zero) SetThreadDpiAwarenessContext(priorDpi); }
        }

        private void PointerActionAt(IntPtr window, string action) {
            Activate(window);
            int x, y, width, height;
            Owner.accLocation(out x, out y, out width, out height, Id);
            var at = new Point { X = x + width / 2, Y = y + height / 2 };
            if (width <= 0 || height <= 0 || GetAncestor(WindowFromPoint(at), 2) != window)
                throw new InvalidOperationException("CLIENT_CONTROL_OBSCURED");
            Point before;
            GetCursorPos(out before);
            try {
                if (!SetCursorPos(at.X, at.Y))
                    throw new InvalidOperationException("CLIENT_INPUT_UNAVAILABLE");
                if (action == "right") {
                    mouse_event(0x0008, 0, 0, 0, UIntPtr.Zero);
                    mouse_event(0x0010, 0, 0, 0, UIntPtr.Zero);
                } else if (action == "open" || action == "click") {
                    int count = action == "open" ? 2 : 1;
                    for (int i = 0; i < count; i++) {
                        mouse_event(0x0002, 0, 0, 0, UIntPtr.Zero);
                        mouse_event(0x0004, 0, 0, 0, UIntPtr.Zero);
                        if (i + 1 < count) Thread.Sleep(60);
                    }
                } else if (action == "scroll-files") {
                    mouse_event(0x0800, 0, 0, unchecked((uint)-1440), UIntPtr.Zero);
                } else if (action == "scroll-files-back") {
                    mouse_event(0x0800, 0, 0, 120, UIntPtr.Zero);
                }
                Thread.Sleep(55);
            } finally { SetCursorPos(before.X, before.Y); }
        }
    }

    private static object Read(Func<object> action) {
        try { return action(); }
        catch (COMException) { return null; }
        catch (ArgumentException) { return null; }
        catch (NotImplementedException) { return null; }
    }

    private static int Number(object value) { return value is int ? (int)value : 0; }

    public static Node Root(int handle) {
        if (handle == 0) return null;
        var id = typeof(Accessibility.IAccessible).GUID;
        Accessibility.IAccessible accessible;
        int error = AccessibleObjectFromWindow(new IntPtr(handle), unchecked((uint)-4), ref id, out accessible);
        return error == 0 && accessible != null ? new Node(accessible, 0, null) : null;
    }

    public static List<Node> Find(Node root, string exact, string pattern, string[] types, bool offscreen, bool compact, bool fileBadge) {
        var found = new List<Node>();
        if (root == null) return found;
        var regex = String.IsNullOrEmpty(pattern) ? null :
            new System.Text.RegularExpressions.Regex(pattern, System.Text.RegularExpressions.RegexOptions.IgnoreCase);
        int budget = 12000;
        if (compact) exact = Compact(exact);
        Search(root, exact, regex, types, offscreen, compact, fileBadge, found, ref budget, 0);
        return found;
    }

    private static void Search(Node root, string exact, System.Text.RegularExpressions.Regex regex,
        string[] types, bool offscreen, bool compact, bool fileBadge, List<Node> found, ref int budget, int depth) {
        if (depth >= 32 || budget <= 0) return;
        foreach (Node node in root.Children()) {
            if (--budget <= 0) return;
            string name = node.Name;
            string normalized = compact ? Compact(name) : name;
            bool badge = fileBadge && normalized == exact + "\u66F4\u65B0" && ContainsUpdateBadge(node, 0);
            if ((String.IsNullOrEmpty(exact) || normalized == exact || badge) &&
                (regex == null || regex.IsMatch(name)) &&
                (types.Length == 0 || Array.IndexOf(types, node.Type) >= 0) &&
                (offscreen || node.Visible)) {
                found.Add(node);
            }
            Search(node, exact, regex, types, offscreen, compact, fileBadge, found, ref budget, depth + 1);
        }
    }

    private static string Compact(string value) {
        return System.Text.RegularExpressions.Regex.Replace(value, @"\s+", "");
    }

    private static bool ContainsUpdateBadge(Node node, int depth) {
        if (depth > 5) return false;
        foreach (Node child in node.Children()) {
            if (child.Name == "\u66F4\u65B0" || ContainsUpdateBadge(child, depth + 1)) return true;
        }
        return false;
    }
}
