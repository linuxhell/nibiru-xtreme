//! Legacy aliases are translated once, before dispatch and session tracking.
pub(super) fn canonical(method: &str) -> &str {
    match method {
        "aria2.getVersion" => "nibiru.getVersion",
        "aria2.addUri" => "nibiru.addUri",
        "aria2.addMetalink" => "nibiru.addMetalink",
        "aria2.addTorrent" => "nibiru.addTorrent",
        "aria2.tellStatus" => "nibiru.tellStatus",
        "aria2.pause" | "aria2.forcePause" => "nibiru.pause",
        "aria2.unpause" => "nibiru.resume",
        "aria2.remove" | "aria2.forceRemove" => "nibiru.remove",
        "aria2.removeDownloadResult" => "nibiru.removeResult",
        "aria2.changeOption" => "nibiru.changeOption",
        "aria2.changeGlobalOption" => "nibiru.changeGlobalOption",
        "aria2.getFiles" => "nibiru.getFiles",
        "aria2.getPeers" => "nibiru.getPeers",
        "aria2.getGlobalStat" => "nibiru.getGlobalStat",
        "aria2.tellActive" => "nibiru.tellActive",
        "aria2.tellWaiting" => "nibiru.tellWaiting",
        "aria2.tellStopped" => "nibiru.tellStopped",
        other => other,
    }
}
