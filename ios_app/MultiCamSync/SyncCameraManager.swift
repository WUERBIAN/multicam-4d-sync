//
//  SyncCameraManager.swift
//  MultiCamSync
//
//  多机位软件同步采集 —— iOS 相机端核心：
//    · AVFoundation 相机管线（1080p@120fps 恒定帧率、关闭防抖、锁定方向）
//    · AE / AF / AWB 一键锁定
//    · URLSessionWebSocketTask 连接 PC 主控台
//    · 简化 NTP 对时（Ping-Pong）+ 预约时间戳触发录制
//

import AVFoundation
import Combine
import CoreImage
import Foundation
import QuartzCore
import UIKit

final class SyncCameraManager: NSObject, ObservableObject {

    // MARK: - 对外状态（UI 绑定）

    enum ConnectionState: Equatable {
        case disconnected, connecting, connected, failed
    }

    @Published private(set) var connectionState: ConnectionState = .disconnected
    @Published private(set) var statusText: String = "未连接"
    /// 实时测得的输出帧率（由视频数据流统计，约每秒更新一次）
    @Published private(set) var currentFPS: Double = 0
    /// 相机管线锁定的目标帧率（120 或 60）
    @Published private(set) var configuredFPS: Double = 0
    @Published private(set) var isLocked: Bool = false
    @Published private(set) var isRecording: Bool = false
    /// 开拍倒计时（秒，向上取整）
    @Published private(set) var countdown: Int = 0
    /// 录制剩余秒数
    @Published private(set) var remainingRecordSec: Double = 0
    @Published private(set) var lastSavedFile: String = ""
    @Published private(set) var offsetMs: Double = 0
    @Published private(set) var rttMs: Double = 0
    @Published private(set) var errorMessage: String = ""

    // MARK: - 画面方向

    /// 用户手动旋转补偿（0 / 90 / 180 / 270），持久化到 UserDefaults
    @Published private(set) var manualRotation: Int = 0
    /// 预览连接实际生效的旋转角（读回系统属性，界面显示与排查用）
    @Published private(set) var appliedRotation: Int = 0
    /// 系统是否接受了期望角度（false = 连接旋转被拒绝或被重置）
    @Published private(set) var rotationOK: Bool = true

    /// 界面方向对应的基准角；只在主线程更新，其它线程只读
    private var baseAngle: Int = 90
    /// 持有预览层本身而不是连接：连接会被系统重建，缓存连接会失效
    private weak var previewLayer: AVCaptureVideoPreviewLayer?
    private var orientationObserver: NSObjectProtocol?
    private var sessionObserver: NSObjectProtocol?

    // MARK: - 相机管线

    let session = AVCaptureSession()
    private let sessionQueue = DispatchQueue(label: "multicam.session")
    private let videoDataQueue = DispatchQueue(label: "multicam.videodata", qos: .userInitiated)
    private let movieOutput = AVCaptureMovieFileOutput()
    private let videoDataOutput = AVCaptureVideoDataOutput()
    private var activeDevice: AVCaptureDevice?
    private var isConfigured = false

    // 帧率统计（由 videoDataQueue 串行访问）
    private var frameCount = 0
    private var lastFpsStamp = CACurrentMediaTime()

    // 预览推流（由 videoDataQueue 串行访问）：低帧率小尺寸 JPEG，仅供 PC 控制台监看
    private var previewEnabled = false
    private var previewIntervalSec: Double = 0.5
    private var lastPreviewStamp: Double = 0
    private let ciContext = CIContext()
    private let previewWidth: CGFloat = 640

    // 录制剩余时长显示
    private var recordStartStamp = CACurrentMediaTime()
    private var recordDurationSec: Double = 0
    private var recordTickTimer: Timer?

    // MARK: - 连接

    /// 机位 ID，由 UI 写入（@AppStorage 持久化）
    var deviceID: String = "cam1"
    private var urlSession: URLSession?
    private var task: URLSessionWebSocketTask?
    private var heartbeatTimer: Timer?

    // MARK: - 本地毫秒时钟（防跳变）

    /// App 启动时计算一次：把单调时钟 CACurrentMediaTime 对齐到 Unix epoch 毫秒。
    /// 之后只使用单调时钟递推，系统在后台校时 / 手动改时间都不会让本机时钟跳变。
    private let bootEpochOffsetMs: Double

    override init() {
        let wallMs = Date().timeIntervalSince1970 * 1000.0
        let monoMs = CACurrentMediaTime() * 1000.0
        self.bootEpochOffsetMs = wallMs - monoMs
        self.manualRotation = UserDefaults.standard.integer(forKey: "manual_rotation")
        super.init()
    }

    deinit {
        if let observer = orientationObserver {
            NotificationCenter.default.removeObserver(observer)
        }
        if let observer = sessionObserver {
            NotificationCenter.default.removeObserver(observer)
        }
        UIDevice.current.endGeneratingDeviceOrientationNotifications()
    }

    /// 本地毫秒时间（Unix epoch 毫秒口径，与 PC 端 time.time()*1000 对应）
    func localNowMs() -> Double {
        return CACurrentMediaTime() * 1000.0 + bootEpochOffsetMs
    }

    // MARK: - 相机配置

    func configureSession() {
        // 防息屏：长时间拍摄不灭屏
        UIApplication.shared.isIdleTimerDisabled = true
        startOrientationObserver()

        switch AVCaptureDevice.authorizationStatus(for: .video) {
        case .authorized:
            sessionQueue.async { self.setupPipeline() }
        case .notDetermined:
            AVCaptureDevice.requestAccess(for: .video) { granted in
                if granted {
                    self.sessionQueue.async { self.setupPipeline() }
                } else {
                    self.report("未授予相机权限")
                }
            }
        default:
            report("请在「设置 → 隐私 → 相机」中允许本 App 访问相机")
        }
    }

    private func setupPipeline() {
        guard !isConfigured else { return }

        session.beginConfiguration()
        // .inputPriority：允许我们自行指定 activeFormat（高帧率必须用这个预设）
        session.sessionPreset = .inputPriority

        // ---- 视频输入 ----
        guard let device = AVCaptureDevice.default(.builtInWideAngleCamera, for: .video, position: .back) else {
            session.commitConfiguration()
            report("找不到后置摄像头")
            return
        }
        do {
            let input = try AVCaptureDeviceInput(device: device)
            guard session.canAddInput(input) else {
                session.commitConfiguration()
                report("无法添加相机输入")
                return
            }
            session.addInput(input)
            activeDevice = device
        } catch {
            session.commitConfiguration()
            report("相机输入创建失败：\(error.localizedDescription)")
            return
        }

        // ---- 音频输入（拍板声参考，可选）----
        if let mic = AVCaptureDevice.default(for: .audio),
           let micInput = try? AVCaptureDeviceInput(device: mic),
           session.canAddInput(micInput) {
            session.addInput(micInput)
        }

        // ---- 录像输出 ----
        guard session.canAddOutput(movieOutput) else {
            session.commitConfiguration()
            report("无法添加录像输出")
            return
        }
        session.addOutput(movieOutput)
        movieOutput.maxRecordedDuration = CMTime(seconds: 35, preferredTimescale: 600)

        // ---- 视频数据输出：仅用于统计实时帧率，帧直接丢弃 ----
        videoDataOutput.alwaysDiscardsLateVideoFrames = true
        videoDataOutput.videoSettings = [
            kCVPixelBufferPixelFormatTypeKey as String: Int(kCVPixelFormatType_420YpCbCr8BiPlanarFullRange)
        ]
        videoDataOutput.setSampleBufferDelegate(self, queue: videoDataQueue)
        if session.canAddOutput(videoDataOutput) {
            session.addOutput(videoDataOutput)
        }

        session.commitConfiguration()

        // 连接属性：关闭防抖 + 按当前界面方向设置旋转角
        if let conn = movieOutput.connection(with: .video) { configureConnection(conn) }
        if let conn = videoDataOutput.connection(with: .video) { configureConnection(conn) }

        // 帧率与分辨率：优先 1920x1080@120fps，否则降级 1080p@60fps
        applyBestFormat(device)

        isConfigured = true
        session.startRunning()

        // 会话启动 + 切换 activeFormat 都会重建连接，旋转属性可能被重置，启动后再应用一次
        sessionQueue.asyncAfter(deadline: .now() + 0.3) { self.refreshOrientation() }
    }

    private func configureConnection(_ conn: AVCaptureConnection) {
        // 关闭防抖：防抖会逐帧裁切/形变画面，破坏相机内参一致性
        if conn.isVideoStabilizationSupported {
            conn.preferredVideoStabilizationMode = .off
        }
        _ = applyRotation(conn, angle: targetAngle())
    }

    // MARK: - 画面方向

    /// 后置相机角度约定：portrait 0° / landscapeRight 90° /
    /// portraitUpsideDown 180° / landscapeLeft 270°。必须在主线程调用。
    private func updateBaseAngle() {
        let scenes = UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }
        let scene = scenes.first(where: { $0.activationState == .foregroundActive }) ?? scenes.first
        let orientation = scene?.interfaceOrientation ?? .landscapeRight

        switch orientation {
        case .portrait: baseAngle = 0
        case .portraitUpsideDown: baseAngle = 180
        case .landscapeRight: baseAngle = 90
        case .landscapeLeft: baseAngle = 270
        default: baseAngle = 90
        }
    }

    /// 目标旋转角 = 界面方向基准角 + 用户手动补偿（任意线程可读，不碰 UIKit）
    private func targetAngle() -> Int {
        let a = (baseAngle + manualRotation) % 360
        return a < 0 ? a + 360 : a
    }

    @available(iOS, deprecated: 17.0)
    private func legacyOrientation(for angle: Int) -> AVCaptureVideoOrientation {
        switch angle {
        case 0: return .portrait
        case 180: return .portraitUpsideDown
        case 270: return .landscapeLeft
        default: return .landscapeRight
        }
    }

    /// 把连接旋转到指定角度并读回校验；iOS 17+ 用 videoRotationAngle，
    /// 旧系统或新 API 拒绝该角度时退回 videoOrientation。
    @discardableResult
    private func applyRotation(_ conn: AVCaptureConnection, angle: Int) -> Bool {
        var ok = false

        if #available(iOS 17.0, *) {
            if conn.isVideoRotationAngleSupported(Double(angle)) {
                conn.videoRotationAngle = Double(angle)
                ok = abs(conn.videoRotationAngle - Double(angle)) < 0.5
            }
        }

        if !ok, conn.isVideoOrientationSupported {
            conn.videoOrientation = legacyOrientation(for: angle)
            ok = true
        }

        DispatchQueue.main.async {
            self.appliedRotation = angle
            self.rotationOK = ok
        }
        return ok
    }

    /// 应用到采集连接（录像 + 视频数据）。必须在 sessionQueue 调用。
    private func applyCaptureRotation(_ angle: Int) {
        if let conn = movieOutput.connection(with: .video) {
            _ = applyRotation(conn, angle: angle)
        }
        if let conn = videoDataOutput.connection(with: .video) {
            _ = applyRotation(conn, angle: angle)
        }
    }

    /// 重新计算并应用方向：预览层在主线程，采集连接在 session 队列。
    /// 切换 activeFormat、重建连接、系统旋转后都必须调用一次，否则连接旋转会被重置。
    func refreshOrientation() {
        let work = {
            self.updateBaseAngle()
            let angle = self.targetAngle()
            // 每次都从预览层现取连接：权限弹窗期间连接为 nil，缓存连接会永久失效
            if let conn = self.previewLayer?.connection {
                _ = self.applyRotation(conn, angle: angle)
            }
            self.sessionQueue.async { self.applyCaptureRotation(angle) }
        }
        if Thread.isMainThread {
            work()
        } else {
            DispatchQueue.main.async(execute: work)
        }
    }

    /// 预览层创建后由 UI 传入（连接要等相机管线跑起来才有，所以这里只记层）
    func attachPreviewLayer(_ layer: AVCaptureVideoPreviewLayer) {
        previewLayer = layer
        refreshOrientation()
    }

    /// 手动旋转 +90°（循环）：机身安装方向与界面方向不一致时补偿
    func cycleManualRotation() {
        let next = (manualRotation + 90) % 360
        manualRotation = next
        UserDefaults.standard.set(next, forKey: "manual_rotation")
        refreshOrientation()
    }

    /// 监听系统旋转与相机管线启动，方向变化 / 连接就绪时重新应用
    func startOrientationObserver() {
        UIDevice.current.beginGeneratingDeviceOrientationNotifications()
        orientationObserver = NotificationCenter.default.addObserver(
            forName: UIDevice.orientationDidChangeNotification,
            object: nil,
            queue: .main
        ) { [weak self] _ in
            self?.refreshOrientation()
        }
        sessionObserver = NotificationCenter.default.addObserver(
            forName: .AVCaptureSessionDidStartRunning,
            object: session,
            queue: .main
        ) { [weak self] _ in
            self?.refreshOrientation()
        }
    }

    private func maxFrameRate(of format: AVCaptureDevice.Format) -> Double {
        return format.videoSupportedFrameRateRanges.map { $0.maxFrameRate }.max() ?? 0
    }

    /// 选取 1920x1080 格式：优先能跑 120fps 的，其次 60fps，最后兜底取帧率最高者
    private func selectFormat(_ device: AVCaptureDevice) -> (AVCaptureDevice.Format, Double)? {
        let candidates = device.formats.filter { fmt in
            let dims = CMVideoFormatDescriptionGetDimensions(fmt.formatDescription)
            return dims.width == 1920 && dims.height == 1080
        }

        for target in [120.0, 60.0] {
            let usable = candidates.filter { fmt in
                fmt.videoSupportedFrameRateRanges.contains { $0.minFrameRate <= target && target <= $0.maxFrameRate }
            }
            if let best = usable.min(by: { a, b in
                abs(maxFrameRate(of: a) - target) < abs(maxFrameRate(of: b) - target)
            }) {
                return (best, target)
            }
        }

        if let fallback = candidates.max(by: { maxFrameRate(of: $0) < maxFrameRate(of: $1) }) {
            return (fallback, maxFrameRate(of: fallback))
        }
        return nil
    }

    private func applyBestFormat(_ device: AVCaptureDevice) {
        guard let (format, fps) = selectFormat(device) else {
            report("该机型不支持 1920x1080 格式")
            return
        }
        do {
            try device.lockForConfiguration()
            device.activeFormat = format
            // 锁死最小/最大帧时长 → 恒定帧率（CFR），避免可变帧率导致后期不同步
            let duration = CMTime(value: 1, timescale: CMTimeScale(fps))
            device.activeVideoMinFrameDuration = duration
            device.activeVideoMaxFrameDuration = duration
            device.unlockForConfiguration()
            DispatchQueue.main.async { self.configuredFPS = fps }
            // 切格式会重建连接，旋转属性要重新应用
            refreshOrientation()
        } catch {
            report("设置高帧率失败：\(error.localizedDescription)")
        }
    }

    // MARK: - AE / AF / AWB 锁定

    /// 一键锁定 / 解锁 曝光、对焦、白平衡
    func setLocked(_ locked: Bool) {
        sessionQueue.async {
            guard let device = self.activeDevice else { return }

            if locked {
                // 先让自动曝光/对焦收敛一下再锁，避免锁在半收敛状态
                self.applyAutoModes(device)
                Thread.sleep(forTimeInterval: 0.6)
            }

            do {
                try device.lockForConfiguration()
                if locked {
                    if device.isExposureModeSupported(.locked) { device.exposureMode = .locked }
                    if device.isFocusModeSupported(.locked) { device.focusMode = .locked }
                    if device.isWhiteBalanceModeSupported(.locked) { device.whiteBalanceMode = .locked }
                } else {
                    if device.isExposureModeSupported(.continuousAutoExposure) { device.exposureMode = .continuousAutoExposure }
                    if device.isFocusModeSupported(.continuousAutoFocus) { device.focusMode = .continuousAutoFocus }
                    if device.isWhiteBalanceModeSupported(.continuousAutoWhiteBalance) { device.whiteBalanceMode = .continuousAutoWhiteBalance }
                }
                device.unlockForConfiguration()
                DispatchQueue.main.async { self.isLocked = locked }
                self.sendStatus(state: locked ? "locked" : "idle")
            } catch {
                self.report("锁定曝光/对焦失败：\(error.localizedDescription)")
            }
        }
    }

    private func applyAutoModes(_ device: AVCaptureDevice) {
        do {
            try device.lockForConfiguration()
            if device.isExposureModeSupported(.continuousAutoExposure) { device.exposureMode = .continuousAutoExposure }
            if device.isFocusModeSupported(.continuousAutoFocus) { device.focusMode = .continuousAutoFocus }
            if device.isWhiteBalanceModeSupported(.continuousAutoWhiteBalance) { device.whiteBalanceMode = .continuousAutoWhiteBalance }
            device.unlockForConfiguration()
        } catch {
            // 忽略：下一步 lockForConfiguration 会再报错
        }
    }

    // MARK: - 能力上报 / 参数调节 / 预览推流

    /// 设备能力：可用帧率列表、变焦范围、曝光范围等（供 PC 控制台渲染调节面板）
    private func capabilities() -> [String: Any] {
        guard let device = activeDevice else { return [:] }

        var seen = Set<Double>()
        var fpsOptions: [[String: Any]] = []
        for fmt in device.formats {
            let dims = CMVideoFormatDescriptionGetDimensions(fmt.formatDescription)
            guard dims.width == 1920, dims.height == 1080 else { continue }
            let maxFps = maxFrameRate(of: fmt)
            guard maxFps > 0 else { continue }
            if seen.insert(maxFps).inserted {
                fpsOptions.append(["w": Int(dims.width), "h": Int(dims.height), "fps": maxFps])
            }
        }
        fpsOptions.sort { ($0["fps"] as? Double ?? 0) > ($1["fps"] as? Double ?? 0) }

        let format = device.activeFormat
        return [
            "fps_options": fpsOptions,
            "zoom_min": Double(device.minAvailableVideoZoomFactor),
            "zoom_max": Double(min(device.maxAvailableVideoZoomFactor, 8.0)),
            "exposure_bias_min": Double(device.minExposureTargetBias),
            "exposure_bias_max": Double(device.maxExposureTargetBias),
            "iso_min": Double(format.minISO),
            "iso_max": Double(format.maxISO),
            "duration_min": CMTimeGetSeconds(format.minExposureDuration),
            "duration_max": CMTimeGetSeconds(format.maxExposureDuration),
            "focus_lock_supported": device.isFocusModeSupported(.locked),
            "wb_lock_supported": device.isWhiteBalanceModeSupported(.locked),
            "exposure_custom_supported": device.isExposureModeSupported(.custom),
            "model": UIDevice.current.model
        ]
    }

    /// 当前相机参数（上报给 PC 控制台显示）
    private func currentParams() -> [String: Any] {
        guard let device = activeDevice else { return [:] }
        let minDur = CMTimeGetSeconds(device.activeVideoMinFrameDuration)
        let fps = minDur > 0 ? 1.0 / minDur : configuredFPS
        return [
            "fps": fps,
            "zoom": Double(device.videoZoomFactor),
            "exposure_mode": exposureModeName(device.exposureMode),
            "exposure_bias": Double(device.exposureTargetBias),
            "exposure_duration": CMTimeGetSeconds(device.exposureDuration),
            "iso": Double(device.iso),
            "focus_mode": focusModeName(device.focusMode),
            "focus_position": Double(device.lensPosition),
            "wb_mode": wbModeName(device.whiteBalanceMode)
        ]
    }

    private func exposureModeName(_ mode: AVCaptureDevice.ExposureMode) -> String {
        switch mode {
        case .locked: return "locked"
        case .custom: return "custom"
        case .autoExpose, .continuousAutoExposure: return "auto"
        @unknown default: return "unknown"
        }
    }

    private func focusModeName(_ mode: AVCaptureDevice.FocusMode) -> String {
        switch mode {
        case .locked: return "locked"
        case .autoFocus, .continuousAutoFocus: return "auto"
        @unknown default: return "unknown"
        }
    }

    private func wbModeName(_ mode: AVCaptureDevice.WhiteBalanceMode) -> String {
        switch mode {
        case .locked: return "locked"
        case .autoWhiteBalance, .continuousAutoWhiteBalance: return "auto"
        @unknown default: return "unknown"
        }
    }

    /// 在 1920x1080 格式内切换到指定帧率（录制过程中不允许切换）
    private func setFrameRate(_ fps: Double, device: AVCaptureDevice) -> String? {
        if movieOutput.isRecording { return "录制中，不能切换帧率" }

        let candidates = device.formats.filter { fmt in
            let dims = CMVideoFormatDescriptionGetDimensions(fmt.formatDescription)
            guard dims.width == 1920, dims.height == 1080 else { return false }
            return fmt.videoSupportedFrameRateRanges.contains { $0.minFrameRate <= fps && fps <= $0.maxFrameRate }
        }
        guard let format = candidates.min(by: { a, b in
            abs(maxFrameRate(of: a) - fps) < abs(maxFrameRate(of: b) - fps)
        }) else {
            return "该机型 1920x1080 不支持 \(Int(fps)) fps"
        }

        do {
            try device.lockForConfiguration()
            device.activeFormat = format
            let duration = CMTime(value: 1, timescale: CMTimeScale(fps))
            device.activeVideoMinFrameDuration = duration
            device.activeVideoMaxFrameDuration = duration
            device.unlockForConfiguration()
            DispatchQueue.main.async { self.configuredFPS = fps }
            refreshOrientation()
            return nil
        } catch {
            return "切换帧率失败：\(error.localizedDescription)"
        }
    }

    /// 应用 PC 下发的参数调节指令（未出现的键保持不变）
    private func applyParams(_ p: [String: Any]) {
        sessionQueue.async {
            guard let device = self.activeDevice else { return }
            var errors: [String] = []

            if let fps = p["fps"] as? Double {
                if let err = self.setFrameRate(fps, device: device) { errors.append(err) }
            }

            do {
                try device.lockForConfiguration()

                // 变焦（焦距）
                if let zoom = p["zoom"] as? Double {
                    let z = max(device.minAvailableVideoZoomFactor,
                                min(CGFloat(zoom), device.maxAvailableVideoZoomFactor))
                    device.videoZoomFactor = z
                }

                // 曝光模式
                if let mode = p["exposure_mode"] as? String {
                    switch mode {
                    case "auto":
                        if device.isExposureModeSupported(.continuousAutoExposure) {
                            device.exposureMode = .continuousAutoExposure
                        }
                    case "locked":
                        if device.isExposureModeSupported(.locked) { device.exposureMode = .locked }
                    case "custom":
                        if device.isExposureModeSupported(.custom) {
                            let fmt = device.activeFormat
                            let durSec = (p["exposure_duration"] as? Double)
                                ?? CMTimeGetSeconds(device.exposureDuration)
                            let clampedDur = max(CMTimeGetSeconds(fmt.minExposureDuration),
                                                 min(durSec, CMTimeGetSeconds(fmt.maxExposureDuration)))
                            let isoRaw = (p["iso"] as? Double) ?? Double(device.iso)
                            let clampedISO = max(fmt.minISO, min(Float(isoRaw), fmt.maxISO))
                            device.setExposureModeCustom(
                                duration: CMTime(seconds: clampedDur, preferredTimescale: 60000),
                                iso: clampedISO,
                                completionHandler: nil
                            )
                        } else {
                            errors.append("该机型不支持手动曝光")
                        }
                    default:
                        break
                    }
                }

                // 曝光补偿
                if let bias = p["exposure_bias"] as? Double {
                    let b = max(device.minExposureTargetBias,
                                min(Float(bias), device.maxExposureTargetBias))
                    device.setExposureTargetBias(b, completionHandler: nil)
                }

                // 对焦模式
                if let fmode = p["focus_mode"] as? String {
                    switch fmode {
                    case "auto":
                        if device.isFocusModeSupported(.continuousAutoFocus) {
                            device.focusMode = .continuousAutoFocus
                        }
                    case "locked":
                        if device.isFocusModeSupported(.locked) { device.focusMode = .locked }
                    default:
                        break
                    }
                }

                // 对焦位置（0 远 ~ 1 近）
                if let pos = p["focus_position"] as? Double, device.isFocusModeSupported(.locked) {
                    device.setFocusModeLocked(lensPosition: Float(max(0.0, min(1.0, pos))),
                                               completionHandler: nil)
                }

                // 白平衡
                if let wbm = p["wb_mode"] as? String {
                    switch wbm {
                    case "auto":
                        if device.isWhiteBalanceModeSupported(.continuousAutoWhiteBalance) {
                            device.whiteBalanceMode = .continuousAutoWhiteBalance
                        }
                    case "locked":
                        if device.isWhiteBalanceModeSupported(.locked) { device.whiteBalanceMode = .locked }
                    default:
                        break
                    }
                }

                device.unlockForConfiguration()
            } catch {
                errors.append("参数设置失败：\(error.localizedDescription)")
            }

            self.sendJSON([
                "type": "param_result",
                "ok": errors.isEmpty,
                "errors": errors,
                "params": self.currentParams()
            ])
        }
    }

    /// 把当前帧缩放成小尺寸 JPEG，通过 WebSocket 推给 PC 控制台监看
    private func emitPreviewFrame(_ sampleBuffer: CMSampleBuffer) {
        guard let pixelBuffer = CMSampleBufferGetImageBuffer(sampleBuffer) else { return }
        let ciImage = CIImage(cvPixelBuffer: pixelBuffer)
        let scale = previewWidth / max(ciImage.extent.width, 1)
        let scaled = ciImage.transformed(by: CGAffineTransform(scaleX: scale, y: scale))
        guard let cgImage = ciContext.createCGImage(scaled, from: scaled.extent) else { return }
        guard let jpeg = UIImage(cgImage: cgImage).jpegData(compressionQuality: 0.5) else { return }

        sendJSON([
            "type": "frame",
            "w": Int(scaled.extent.width),
            "h": Int(scaled.extent.height),
            "t": localNowMs(),
            "data": jpeg.base64EncodedString()
        ])
    }

    // MARK: - WebSocket 连接

    func connect(host: String, port: Int = 8765) {
        disconnect()
        let trimmed = host.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty else {
            report("请先填写 PC IP")
            return
        }
        guard let url = URL(string: "ws://\(trimmed):\(port)") else {
            report("PC 地址格式不正确：\(trimmed)")
            return
        }

        let config = URLSessionConfiguration.default
        config.timeoutIntervalForRequest = 10
        config.waitsForConnectivity = false
        let session = URLSession(configuration: config)
        urlSession = session
        task = session.webSocketTask(with: url)
        task?.resume()

        DispatchQueue.main.async {
            self.connectionState = .connecting
            self.statusText = "连接中…"
        }

        receiveLoop()
        sendJSON([
            "type": "register",
            "device_id": deviceID,
            "fps": configuredFPS,
            "model": UIDevice.current.model
        ])
        // 相机管线可能还没配置完，稍后异步补报一次能力与当前参数
        sessionQueue.async {
            self.sendJSON([
                "type": "caps",
                "caps": self.capabilities(),
                "params": self.currentParams()
            ])
        }
        startHeartbeat()
    }

    func disconnect() {
        stopHeartbeat()
        stopRecordTick()
        scheduleTimer?.cancel()
        scheduleTimer = nil
        task?.cancel(with: .goingAway, reason: nil)
        task = nil
        urlSession?.invalidateAndCancel()
        urlSession = nil
        DispatchQueue.main.async {
            self.connectionState = .disconnected
            self.statusText = "未连接"
            self.countdown = 0
        }
    }

    private func receiveLoop() {
        task?.receive { [weak self] result in
            guard let self = self else { return }
            switch result {
            case .success(let message):
                switch message {
                case .string(let text):
                    self.handle(text: text)
                case .data(let data):
                    if let text = String(data: data, encoding: .utf8) { self.handle(text: text) }
                @unknown default:
                    break
                }
                self.receiveLoop()
            case .failure(let error):
                DispatchQueue.main.async {
                    self.connectionState = .failed
                    self.statusText = "连接断开"
                    self.errorMessage = error.localizedDescription
                }
            }
        }
    }

    private func handle(text: String) {
        guard let data = text.data(using: .utf8),
              let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
              let type = obj["type"] as? String else { return }

        switch type {
        case "ping":
            // 立即回 pong，t1 = 手机收到 ping 的本地毫秒时间
            markConnected()
            let t1 = localNowMs()
            sendJSON([
                "type": "pong",
                "seq": obj["seq"] ?? 0,
                "t0": obj["t0"] ?? 0,
                "t1": t1
            ])

        case "sync_result":
            let offset = (obj["offset_ms"] as? Double) ?? 0
            let rtt = (obj["rtt_ms"] as? Double) ?? 0
            DispatchQueue.main.async {
                self.offsetMs = offset
                self.rttMs = rtt
                self.connectionState = .connected
                self.statusText = "已对时 offset \(String(format: "%.1f", offset))ms"
            }

        case "lock_camera":
            let locked = (obj["locked"] as? Bool) ?? true
            setLocked(locked)

        case "set_params":
            if let params = obj["params"] as? [String: Any] {
                applyParams(params)
            }

        case "get_caps":
            sessionQueue.async {
                self.sendJSON([
                    "type": "caps",
                    "caps": self.capabilities(),
                    "params": self.currentParams()
                ])
            }

        case "set_preview":
            let enabled = (obj["enabled"] as? Bool) ?? false
            var fps = (obj["fps"] as? Double) ?? 2.0
            if fps <= 0 { fps = 2.0 }
            videoDataQueue.async {
                self.previewEnabled = enabled
                self.previewIntervalSec = 1.0 / max(0.5, min(fps, 10.0))
            }
            sendJSON(["type": "preview_state", "enabled": enabled, "fps": fps])

        case "schedule_record":
            let scene = (obj["scene"] as? String) ?? "scene"
            let take = (obj["take"] as? String) ?? "1"
            let target = (obj["target_phone_ms"] as? Double) ?? 0
            let duration = (obj["duration_sec"] as? Double) ?? 10
            scheduleRecording(scene: scene, take: take, targetPhoneMs: target, durationSec: duration)

        default:
            break
        }
    }

    private func sendJSON(_ dict: [String: Any]) {
        guard let task = task,
              let data = try? JSONSerialization.data(withJSONObject: dict),
              let text = String(data: data, encoding: .utf8) else { return }
        task.send(.string(text)) { [weak self] error in
            if let error = error {
                DispatchQueue.main.async { self?.errorMessage = "发送失败：\(error.localizedDescription)" }
            }
        }
    }

    private func sendStatus(state: String?) {
        sessionQueue.async {
            let params = self.currentParams()
            DispatchQueue.main.async {
                var payload: [String: Any] = [
                    "type": "status",
                    "fps": self.currentFPS > 0 ? self.currentFPS : self.configuredFPS,
                    "configured_fps": self.configuredFPS,
                    "locked": self.isLocked,
                    "recording": self.isRecording,
                    "rotation": self.appliedRotation,
                    "rotation_ok": self.rotationOK,
                    "manual_rotation": self.manualRotation,
                    "params": params
                ]
                if let state = state { payload["state"] = state }
                self.sendJSON(payload)
            }
        }
    }

    private func startHeartbeat() {
        stopHeartbeat()
        let timer = Timer(timeInterval: 2.0, repeats: true) { [weak self] _ in
            self?.sendStatus(state: nil)
        }
        RunLoop.main.add(timer, forMode: .common)
        heartbeatTimer = timer
    }

    private func stopHeartbeat() {
        heartbeatTimer?.invalidate()
        heartbeatTimer = nil
    }

    // MARK: - 预约开拍

    private var scheduleTimer: DispatchSourceTimer?

    /// 到 targetPhoneMs（本机毫秒时钟）时自动开始录制
    private func scheduleRecording(scene: String, take: String, targetPhoneMs: Double, durationSec: Double) {
        DispatchQueue.main.async {
            self.scheduleTimer?.cancel()

            let timer = DispatchSource.makeTimerSource(queue: .main)
            timer.schedule(deadline: .now(), repeating: .milliseconds(2), leeway: .milliseconds(1))
            timer.setEventHandler { [weak self] in
                guard let self = self else { return }
                let remain = targetPhoneMs - self.localNowMs()
                if remain <= 0 {
                    self.scheduleTimer?.cancel()
                    self.scheduleTimer = nil
                    self.countdown = 0
                    self.beginRecording(scene: scene, take: take, durationSec: durationSec)
                } else {
                    // 只有整数值变化时才写 @Published，避免 2ms 轮询造成界面频繁刷新
                    let c = Int(ceil(remain / 1000.0))
                    if c != self.countdown { self.countdown = c }
                }
            }
            self.scheduleTimer = timer
            timer.resume()
            self.statusText = "已预约，等待开拍"
        }
        sendStatus(state: "scheduled")
    }

    private func beginRecording(scene: String, take: String, durationSec: Double) {
        let safeScene = scene.isEmpty ? "scene" : scene
        let safeTake = take.isEmpty ? "1" : take
        let safeID = deviceID.isEmpty ? "cam" : deviceID
        let fileName = "\(safeScene)_\(safeTake)_\(safeID).mp4"
        let url = documentsURL().appendingPathComponent(fileName)

        sessionQueue.async {
            if FileManager.default.fileExists(atPath: url.path) {
                try? FileManager.default.removeItem(at: url)
            }
            guard !self.movieOutput.isRecording else { return }
            // 开拍前确保成片方向正确（连接旋转可能已被重置）
            self.applyCaptureRotation(self.targetAngle())
            self.movieOutput.startRecording(to: url, recordingDelegate: self)

            DispatchQueue.main.async {
                self.isRecording = true
                self.remainingRecordSec = durationSec
                self.statusText = "录制中"
                self.startRecordTick(durationSec: durationSec)
            }
            self.sendStatus(state: "recording")

            // 到时长自动停止
            self.sessionQueue.asyncAfter(deadline: .now() + durationSec) {
                if self.movieOutput.isRecording {
                    self.movieOutput.stopRecording()
                }
            }
        }
    }

    func documentsURL() -> URL {
        return FileManager.default.urls(for: .documentDirectory, in: .userDomainMask)[0]
    }

    /// 录制期间刷新剩余秒数（仅用于 UI 显示）
    private func startRecordTick(durationSec: Double) {
        recordTickTimer?.invalidate()
        recordStartStamp = CACurrentMediaTime()
        recordDurationSec = durationSec
        let timer = Timer(timeInterval: 0.1, repeats: true) { [weak self] _ in
            guard let self = self else { return }
            let elapsed = CACurrentMediaTime() - self.recordStartStamp
            self.remainingRecordSec = max(0, self.recordDurationSec - elapsed)
        }
        RunLoop.main.add(timer, forMode: .common)
        recordTickTimer = timer
    }

    private func stopRecordTick() {
        recordTickTimer?.invalidate()
        recordTickTimer = nil
    }

    /// 收到 PC 任意消息即视为链路可用
    private func markConnected() {
        DispatchQueue.main.async {
            if self.connectionState != .connected {
                self.connectionState = .connected
                self.statusText = "已连接"
            }
        }
    }

    private func report(_ message: String) {
        DispatchQueue.main.async {
            self.errorMessage = message
            self.statusText = message
        }
    }
}

// MARK: - AVCaptureFileOutputRecordingDelegate

extension SyncCameraManager: AVCaptureFileOutputRecordingDelegate {
    func fileOutput(_ output: AVCaptureFileOutput,
                    didFinishRecordingTo outputFileURL: URL,
                    from connections: [AVCaptureConnection],
                    error: Error?) {
        DispatchQueue.main.async {
            self.stopRecordTick()
            self.isRecording = false
            self.remainingRecordSec = 0
            if let error = error {
                self.errorMessage = "录制失败：\(error.localizedDescription)"
                self.statusText = "录制失败"
                self.sendStatus(state: "error")
            } else {
                self.lastSavedFile = outputFileURL.lastPathComponent
                self.statusText = "已保存 \(self.lastSavedFile)"
                self.sendJSON([
                    "type": "record_done",
                    "file": outputFileURL.lastPathComponent
                ])
                self.sendStatus(state: "idle")
            }
        }
    }
}

// MARK: - AVCaptureVideoDataOutputSampleBufferDelegate（帧率统计）

extension SyncCameraManager: AVCaptureVideoDataOutputSampleBufferDelegate {
    func captureOutput(_ output: AVCaptureOutput,
                       didOutput sampleBuffer: CMSampleBuffer,
                       from connection: AVCaptureConnection) {
        frameCount += 1
        let now = CACurrentMediaTime()

        // 预览推流：低帧率小图，与录制互不影响
        if previewEnabled, now - lastPreviewStamp >= previewIntervalSec {
            lastPreviewStamp = now
            emitPreviewFrame(sampleBuffer)
        }

        let elapsed = now - lastFpsStamp
        guard elapsed >= 1.0 else { return }

        let fps = Double(frameCount) / elapsed
        frameCount = 0
        lastFpsStamp = now
        DispatchQueue.main.async { self.currentFPS = fps }
    }
}
