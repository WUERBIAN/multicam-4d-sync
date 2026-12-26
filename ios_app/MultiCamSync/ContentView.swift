//
//  ContentView.swift
//  MultiCamSync
//
//  全屏相机预览 + 顶部状态栏 + 居中倒计时/REC + 底部快捷面板
//

import AVFoundation
import SwiftUI

// MARK: - 相机预览

struct CameraPreviewView: UIViewRepresentable {
    let session: AVCaptureSession
    let onReady: (AVCaptureConnection) -> Void

    func makeUIView(context: Context) -> PreviewUIView {
        let view = PreviewUIView()
        view.videoPreviewLayer.session = session
        view.videoPreviewLayer.videoGravity = .resizeAspect
        // 连接在 session 配置完成后才可用；分两次重试，避免启动慢时错过设置方向的时机
        for delay in [0.6, 1.6] {
            DispatchQueue.main.asyncAfter(deadline: .now() + delay) {
                if let conn = view.videoPreviewLayer.connection {
                    self.onReady(conn)
                }
            }
        }
        return view
    }

    func updateUIView(_ uiView: PreviewUIView, context: Context) {
        if uiView.videoPreviewLayer.session !== session {
            uiView.videoPreviewLayer.session = session
        }
    }
}

final class PreviewUIView: UIView {
    override class var layerClass: AnyClass { AVCaptureVideoPreviewLayer.self }

    var videoPreviewLayer: AVCaptureVideoPreviewLayer {
        return layer as! AVCaptureVideoPreviewLayer
    }
}

// MARK: - 主界面

struct ContentView: View {
    @StateObject private var camera = SyncCameraManager()

    /// PC 主控台 IP 与机位 ID 持久化记住，下次启动自动填好
    @AppStorage("pc_ip") private var pcIP: String = "192.168.137.1"
    @AppStorage("device_id") private var deviceID: String = "cam1"

    @FocusState private var focusedField: Field?
    private enum Field { case ip, deviceID }

    var body: some View {
        ZStack {
            CameraPreviewView(session: camera.session) { conn in
                camera.attachPreviewConnection(conn)
            }
            .ignoresSafeArea()

            // 轻微压暗，保证叠加文字可读
            Color.black.opacity(0.18).ignoresSafeArea()

            VStack(spacing: 0) {
                topBar
                Spacer()
                centerIndicator
                Spacer()
                bottomPanel
            }
            .padding(.horizontal, 16)
            .padding(.vertical, 10)
        }
        .preferredColorScheme(.dark)
        .onAppear {
            camera.deviceID = deviceID
            camera.configureSession()
        }
        .onChange(of: deviceID) { newValue in
            camera.deviceID = newValue
        }
    }

    // MARK: 顶部状态栏

    private var dotColor: Color {
        switch camera.connectionState {
        case .connected: return .green
        case .connecting: return .yellow
        case .failed: return .red
        case .disconnected: return .gray
        }
    }

    private var topBar: some View {
        HStack(spacing: 10) {
            Circle()
                .fill(dotColor)
                .frame(width: 12, height: 12)
                .overlay(Circle().stroke(Color.black.opacity(0.4), lineWidth: 1))

            Text(camera.statusText)
                .font(.system(size: 15, weight: .medium))
                .lineLimit(1)

            Spacer()

            if camera.isLocked {
                Text("AE/AF/AWB 已锁")
                    .font(.system(size: 12, weight: .semibold))
                    .padding(.horizontal, 8)
                    .padding(.vertical, 4)
                    .background(Color.purple.opacity(0.85))
                    .cornerRadius(8)
            }

            Text(fpsText)
                .font(.system(size: 13, weight: .semibold, design: .monospaced))
                .padding(.horizontal, 10)
                .padding(.vertical, 5)
                .background(Color.black.opacity(0.55))
                .cornerRadius(8)
        }
        .foregroundColor(.white)
        .padding(.horizontal, 12)
        .padding(.vertical, 10)
        .background(Color.black.opacity(0.45))
        .cornerRadius(12)
    }

    private var fpsText: String {
        let fps = camera.currentFPS > 0 ? camera.currentFPS : camera.configuredFPS
        guard fps > 0 else { return "FPS --" }
        return String(format: "%.0f fps", fps)
    }

    private var rotationText: String {
        var text = "方向 \(camera.appliedRotation)°"
        if camera.manualRotation != 0 { text += " 补偿\(camera.manualRotation)°" }
        if !camera.rotationOK { text += " 未生效" }
        return text
    }

    // MARK: 居中倒计时 / REC

    @ViewBuilder
    private var centerIndicator: some View {
        if camera.isRecording {
            VStack(spacing: 8) {
                HStack(spacing: 10) {
                    Circle()
                        .fill(Color.red)
                        .frame(width: 18, height: 18)
                    Text("REC")
                        .font(.system(size: 56, weight: .heavy, design: .rounded))
                }
                Text(String(format: "%.1f s", camera.remainingRecordSec))
                    .font(.system(size: 24, weight: .semibold, design: .monospaced))
            }
            .foregroundColor(.white)
            .shadow(color: .black.opacity(0.6), radius: 8, x: 0, y: 2)
        } else if camera.countdown > 0 {
            Text("\(camera.countdown)")
                .font(.system(size: 140, weight: .heavy, design: .rounded))
                .foregroundColor(.white)
                .shadow(color: .black.opacity(0.6), radius: 12, x: 0, y: 3)
        }
    }

    // MARK: 底部快捷面板

    private var isConnected: Bool {
        if case .connected = camera.connectionState { return true }
        if case .connecting = camera.connectionState { return true }
        return false
    }

    private var bottomPanel: some View {
        VStack(spacing: 10) {
            HStack(spacing: 10) {
                VStack(alignment: .leading, spacing: 4) {
                    Text("PC IP")
                        .font(.system(size: 11))
                        .foregroundColor(.white.opacity(0.7))
                    TextField("192.168.137.1", text: $pcIP)
                        .textFieldStyle(.plain)
                        .keyboardType(.numbersAndPunctuation)
                        .autocorrectionDisabled()
                        .textInputAutocapitalization(.never)
                        .focused($focusedField, equals: .ip)
                        .font(.system(size: 16, design: .monospaced))
                        .padding(.horizontal, 10)
                        .padding(.vertical, 8)
                        .background(Color.white.opacity(0.12))
                        .cornerRadius(8)
                }

                VStack(alignment: .leading, spacing: 4) {
                    Text("机位 ID")
                        .font(.system(size: 11))
                        .foregroundColor(.white.opacity(0.7))
                    TextField("cam1", text: $deviceID)
                        .textFieldStyle(.plain)
                        .autocorrectionDisabled()
                        .textInputAutocapitalization(.never)
                        .focused($focusedField, equals: .deviceID)
                        .font(.system(size: 16, design: .monospaced))
                        .padding(.horizontal, 10)
                        .padding(.vertical, 8)
                        .background(Color.white.opacity(0.12))
                        .cornerRadius(8)
                }
                .frame(width: 130)
            }

            HStack(spacing: 10) {
                Button {
                    focusedField = nil
                    camera.deviceID = deviceID
                    if isConnected {
                        camera.disconnect()
                    } else {
                        camera.connect(host: pcIP)
                    }
                } label: {
                    Text(isConnected ? "断开" : "连接")
                        .font(.system(size: 16, weight: .semibold))
                        .frame(maxWidth: .infinity)
                        .padding(.vertical, 12)
                        .background(isConnected ? Color.red.opacity(0.85) : Color.blue.opacity(0.9))
                        .cornerRadius(10)
                }

                Button {
                    focusedField = nil
                    camera.setLocked(!camera.isLocked)
                } label: {
                    Text(camera.isLocked ? "解锁曝光/对焦" : "锁曝光/对焦")
                        .font(.system(size: 16, weight: .semibold))
                        .frame(maxWidth: .infinity)
                        .padding(.vertical, 12)
                        .background(Color.purple.opacity(0.9))
                        .cornerRadius(10)
                }
            }

            HStack(spacing: 10) {
                Button {
                    focusedField = nil
                    camera.cycleManualRotation()
                } label: {
                    Text("画面旋转 +90°")
                        .font(.system(size: 14, weight: .semibold))
                        .frame(maxWidth: .infinity)
                        .padding(.vertical, 10)
                        .background(Color.white.opacity(0.16))
                        .cornerRadius(10)
                }

                Text(rotationText)
                    .font(.system(size: 12, design: .monospaced))
                    .foregroundColor(camera.rotationOK ? .white.opacity(0.85) : .orange)
                    .lineLimit(1)
            }

            HStack {
                Text(camera.lastSavedFile.isEmpty ? "尚未保存文件" : "最近保存：\(camera.lastSavedFile)")
                    .font(.system(size: 12, design: .monospaced))
                    .foregroundColor(.white.opacity(0.85))
                    .lineLimit(1)
                    .truncationMode(.middle)
                Spacer()
                if camera.rttMs > 0 {
                    Text(String(format: "rtt %.1fms / offset %.1fms", camera.rttMs, camera.offsetMs))
                        .font(.system(size: 11, design: .monospaced))
                        .foregroundColor(.white.opacity(0.65))
                }
            }

            if !camera.errorMessage.isEmpty {
                Text(camera.errorMessage)
                    .font(.system(size: 12))
                    .foregroundColor(.orange)
                    .lineLimit(2)
                    .frame(maxWidth: .infinity, alignment: .leading)
            }
        }
        .foregroundColor(.white)
        .padding(14)
        .background(Color.black.opacity(0.5))
        .cornerRadius(14)
    }
}

struct ContentView_Previews: PreviewProvider {
    static var previews: some View {
        ContentView()
    }
}
