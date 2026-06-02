package com.emanueledipietro.remodex.model

data class RemodexRuntimeConnectionPresentation(
    val id: String = "local",
    val transport: String = "local",
    val remoteHost: String? = null,
    val displayName: String = "Local Mac",
) {
    val isRemote: Boolean
        get() = transport.equals("remote", ignoreCase = true) || !remoteHost.isNullOrBlank()

    val projectLabel: String?
        get() = if (isRemote) {
            remoteHost?.trim()?.takeIf(String::isNotEmpty)
                ?: displayName.trim().takeIf(String::isNotEmpty)
        } else {
            null
        }
}
