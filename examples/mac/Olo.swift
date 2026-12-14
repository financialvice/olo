import AppKit
import SwiftUI

private let showHost = Notification.Name("health.clad.olo.showHost")

struct HostView: View {
    @ObservedObject var host: Olo

    var body: some View {
        VStack(alignment: .leading, spacing: 20) {
            HStack(spacing: 14) {
                Image(systemName: "desktopcomputer")
                    .font(.system(size: 30, weight: .light))
                    .accessibilityHidden(true)
                VStack(alignment: .leading, spacing: 4) {
                    Text(ProcessInfo.processInfo.hostName).font(.title2.weight(.semibold))
                    HStack(spacing: 6) {
                        Circle().fill(host.message == "Connected" ? Color.green : Color.secondary)
                            .frame(width: 7, height: 7)
                        Text(host.message).foregroundStyle(.secondary)
                    }
                }
                Spacer()
                if host.canPause {
                    Button(host.paused ? "Resume" : "Pause", action: host.pause)
                }
            }
            Divider()
            HStack {
                Label("Work folder", systemImage: "folder")
                Spacer()
                Button("~/.olo/work", action: host.folder)
                    .font(.system(.body, design: .monospaced))
                    .buttonStyle(.link)
                    .help("Show in Finder")
            }
            HStack {
                Button("Pair this Mac…", action: host.pair)
                Spacer()
                Text(URL(string: host.origin)?.host ?? host.origin)
                    .font(.caption).foregroundStyle(.secondary)
            }
        }
        .padding(24)
        .frame(width: 420)
    }
}

@MainActor
final class Olo: NSObject, NSApplicationDelegate, ObservableObject {
    @Published var message = "Connecting…"
    @Published var paused = false
    @Published var canPause = false
    private lazy var window: NSWindow = {
        let w = NSWindow(contentViewController: NSHostingController(rootView: HostView(host: self)))
        w.title = "Olo"
        w.styleMask = [.titled, .closable, .miniaturizable]
        w.isReleasedWhenClosed = false
        w.center()
        return w
    }()
    let origin = ProcessInfo.processInfo.environment["OLO_URL"] ?? "https://olo.clad-health.workers.dev"
    let root = FileManager.default.homeDirectoryForCurrentUser.appendingPathComponent(".olo")
    var pairing: URL { root.appendingPathComponent("pair") }
    let item = NSStatusBar.system.statusItem(withLength: NSStatusItem.variableLength)
    let status = NSMenuItem()
    let toggle = NSMenuItem(title: "Pause host", action: #selector(pause), keyEquivalent: "")
    var agent: Process?
    var task: Task<Void, Never>?

    func applicationDidFinishLaunching(_ notification: Notification) {
        let main = NSMenu()
        let file = NSMenu(title: "Olo")
        file.addItem(withTitle: "Close Window", action: #selector(NSWindow.performClose(_:)), keyEquivalent: "w")
        main.addItem(withTitle: "Olo", action: nil, keyEquivalent: "").submenu = file
        let edit = NSMenu(title: "Edit")
        edit.addItem(withTitle: "Paste", action: #selector(NSText.paste(_:)), keyEquivalent: "v")
        edit.addItem(withTitle: "Select All", action: #selector(NSText.selectAll(_:)), keyEquivalent: "a")
        main.addItem(withTitle: "Edit", action: nil, keyEquivalent: "").submenu = edit
        NSApp.mainMenu = main

        let menu = NSMenu()
        menu.autoenablesItems = false
        status.isEnabled = false
        menu.addItem(status)
        menu.addItem(.separator())
        menu.addItem(withTitle: "Show Olo", action: #selector(present), keyEquivalent: "o")
        menu.addItem(withTitle: "Show work folder", action: #selector(folder), keyEquivalent: "")
        menu.addItem(toggle)
        menu.addItem(withTitle: "Pair this Mac…", action: #selector(pair), keyEquivalent: "")
        for entry in menu.items { entry.target = self }
        item.menu = menu
        DistributedNotificationCenter.default().addObserver(
            self, selector: #selector(present), name: showHost, object: nil
        )
        start()
        if !FileManager.default.fileExists(atPath: pairing.path) { present() }
    }

    func applicationShouldHandleReopen(_ sender: NSApplication, hasVisibleWindows flag: Bool) -> Bool {
        present()
        return true
    }

    @objc func present(_ sender: Any? = nil) {
        NSApp.activate(ignoringOtherApps: true)
        window.makeKeyAndOrderFront(nil)
    }

    func show(_ message: String) {
        self.message = message
        canPause = paused || agent != nil || message == "Connecting…" || message == "Reconnecting…"
        toggle.isEnabled = canPause
        status.title = message
        item.button?.toolTip = "Olo · " + message
        let icon = message == "Connected" ? "circle.fill" : "circle.dashed"
        item.button?.image = NSImage(systemSymbolName: icon, accessibilityDescription: "Olo")
    }

    @objc func folder() {
        let work = root.appendingPathComponent("work")
        do {
            try FileManager.default.createDirectory(at: work, withIntermediateDirectories: true)
            NSWorkspace.shared.open(work)
        } catch { NSApp.presentError(error) }
    }

    func stop() {
        task?.cancel()
        if let p = agent, p.isRunning { p.terminate() }
        agent = nil
    }

    @objc func pause() {
        paused.toggle()
        toggle.title = paused ? "Resume host" : "Pause host"
        if paused {
            stop()
            show("Paused")
        } else {
            start()
        }
    }

    @objc func pair() {
        NSApp.activate(ignoringOtherApps: true)
        let alert = NSAlert()
        alert.messageText = "Pair this Mac with Olo"
        alert.informativeText = "Paste a host pairing key from your Olo account. That account will be able to run commands as you on this Mac. Pairing replaces the current connection."
        let field = NSSecureTextField(frame: NSRect(x: 0, y: 0, width: 320, height: 24))
        alert.accessoryView = field
        alert.window.initialFirstResponder = field
        alert.addButton(withTitle: "Pair")
        alert.addButton(withTitle: "Cancel")
        guard alert.runModal() == .alertFirstButtonReturn else { return }
        let key = field.stringValue.trimmingCharacters(in: .whitespacesAndNewlines)
        guard key.range(of: "^[0-9a-f]{64}[.][0-9a-f-]{36}$", options: .regularExpression) != nil else {
            let invalid = NSAlert()
            invalid.messageText = "Invalid pairing key"
            invalid.informativeText = "Copy the full key from the host page in Olo."
            invalid.runModal()
            return
        }
        do {
            try Data(key.utf8).write(to: pairing, options: .atomic)
            stop()
            paused = false
            toggle.title = "Pause host"
            start()
        } catch { show(error.localizedDescription) }
    }

    func start(delay: UInt64 = 0) {
        guard !paused, agent == nil else { return }
        guard let key = try? String(contentsOf: pairing, encoding: .utf8).trimmingCharacters(in: .whitespacesAndNewlines) else {
            show("Pair this Mac to get started")
            return
        }
        show(delay > 0 ? "Reconnecting…" : "Connecting…")
        task = Task {
            do {
                try await Task.sleep(nanoseconds: delay * 1_000_000_000)
                var req = URLRequest(url: URL(string: origin + "/agent.js")!, cachePolicy: .reloadIgnoringLocalCacheData, timeoutInterval: 30)
                req.setValue("Bearer " + key, forHTTPHeaderField: "Authorization")
                let (data, response) = try await URLSession.shared.data(for: req)
                try Task.checkCancellation()
                let code = (response as? HTTPURLResponse)?.statusCode
                if code == 401 || code == 404 { show("Pairing expired"); return }
                guard code == 200, response.mimeType == "text/javascript", response.url == req.url else {
                    throw URLError(.badServerResponse)
                }
                let script = root.appendingPathComponent("agent.js")
                try data.write(to: script, options: .atomic)
                let process = Process()
                process.executableURL = URL(fileURLWithPath: CommandLine.arguments[1])
                process.arguments = [script.path, origin.replacingOccurrences(of: "https:", with: "wss:") + "/connect", root.path]
                process.environment = ProcessInfo.processInfo.environment.merging(["OLO_PAIR": key, "OLO_PARENT": String(getpid())]) { _, new in new }
                let pipe = Pipe()
                process.standardOutput = pipe
                pipe.fileHandleForReading.readabilityHandler = { handle in
                    let bytes = handle.availableData
                    if bytes.isEmpty { handle.readabilityHandler = nil; return }
                    let output = String(decoding: bytes, as: UTF8.self)
                    Task { @MainActor in
                        guard self.agent === process else { return }
                        self.show(output.hasPrefix("connected ") ? "Connected" : "Reconnecting…")
                    }
                }
                process.terminationHandler = { p in
                    Task { @MainActor in
                        guard self.agent === p else { return }
                        self.agent = nil
                        if p.terminationStatus == 0 { self.show("Disconnected"); return }
                        self.start(delay: p.terminationStatus == 75 ? 0 : 5)
                    }
                }
                try process.run()
                agent = process
            } catch {
                if !Task.isCancelled { start(delay: 10) }
            }
        }
    }
}

if CommandLine.arguments.count < 2 {
    let launch = Process()
    launch.executableURL = URL(fileURLWithPath: "/bin/launchctl")
    launch.arguments = ["kickstart", "gui/\(getuid())/health.clad.olo"]
    try launch.run()
    launch.waitUntilExit()
    DistributedNotificationCenter.default().postNotificationName(showHost, object: nil, userInfo: nil, deliverImmediately: true)
    exit(launch.terminationStatus)
}
umask(0o077)
let app = NSApplication.shared
let delegate = Olo()
app.delegate = delegate
app.setActivationPolicy(.accessory)
app.run()
