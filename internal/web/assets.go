// Package web 提供 TG搬运工 的嵌入式前端页面。
//
// 前端为单个 index.html（内嵌 CSS/JS、SVG 图标），通过相对路径
// api/... 调用后端 REST 接口、api/events 接收 SSE 实时进度，
// 以适配飞牛统一网关入口（/app/tgporter，无尾斜杠）。
package web

import _ "embed"

// IndexHTML 是嵌入的前端单页应用 HTML。
//
//go:embed index.html
var IndexHTML []byte
