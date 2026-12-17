@AGENTS.md

# Claude Code 入口

建议从仓库根目录启动。若子目录未列出项目技能，先核对 Git 根目录识别。在项目内用 `/技能名` 选择任务。例如 `/kafka-event-processing` 用于排查消费重放。`.claude/skills/` 只提供入口，执行时读取其指向的共享文件。路径相对该共享文件解析。
