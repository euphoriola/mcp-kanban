@echo off
setlocal EnableExtensions

chcp 65001 >nul 2>&1
cd /d "%~dp0"

set "EXIT_CODE=0"
set "IS_EXPLORER_LAUNCH=0"
setlocal EnableDelayedExpansion
set "_CMD=!cmdcmdline!"
if not "!_CMD!"=="!_CMD:/c=!" (
    if not "!_CMD!"=="!_CMD:""%~f0""=!" (
        endlocal & set "IS_EXPLORER_LAUNCH=1"
        goto :after_launch_detect
    )
)
endlocal
:after_launch_detect

rem --- Ensure uv is available on PATH ---
where uv >nul 2>&1
if errorlevel 1 (
    if exist "%USERPROFILE%\.local\bin\uv.exe" (
        set "PATH=%USERPROFILE%\.local\bin;%PATH%"
    ) else if exist "%USERPROFILE%\.cargo\bin\uv.exe" (
        set "PATH=%USERPROFILE%\.cargo\bin;%PATH%"
    )
)

where uv >nul 2>&1
if errorlevel 1 (
    echo [mcp-kanban] ERROR: 'uv' not found on PATH.
    echo [mcp-kanban] Install uv in PowerShell:
    echo   powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
    set "EXIT_CODE=1"
    goto :finish
)

where git >nul 2>&1
if errorlevel 1 (
    echo [mcp-kanban] ERROR: 'git' not found on PATH.
    echo [mcp-kanban] Please install Git for Windows and ensure 'git' is on PATH.
    set "EXIT_CODE=1"
    goto :finish
)

rem Avoid noisy cross-drive hardlink warnings on Windows (e.g. C: cache -> D: repo)
if not defined UV_LINK_MODE set "UV_LINK_MODE=copy"

rem --- Defaults (can be overridden by env vars or CLI flags) ---
if not defined MCP_KANBAN_HOST set "MCP_KANBAN_HOST=127.0.0.1"
if not defined MCP_KANBAN_PORT set "MCP_KANBAN_PORT=8765"
if not defined MCP_KANBAN_CONFIG set "MCP_KANBAN_CONFIG=agents.yaml"
if not defined MCP_KANBAN_ENV set "MCP_KANBAN_ENV=.env"
if not defined MCP_KANBAN_LOG_LEVEL set "MCP_KANBAN_LOG_LEVEL=info"

set "HAS_HELP=0"
set "HAS_CUSTOM_CONFIG=0"
set "DISPLAY_HOST=%MCP_KANBAN_HOST%"
set "DISPLAY_PORT=%MCP_KANBAN_PORT%"

call :parse_args %*

if "%HAS_HELP%"=="1" (
    uv run mcp-kanban %*
    set "EXIT_CODE=%ERRORLEVEL%"
    goto :finish
)

rem --- First-time config bootstrap ---
if "%HAS_CUSTOM_CONFIG%"=="0" (
    if not exist "%MCP_KANBAN_CONFIG%" (
        echo [mcp-kanban] '%MCP_KANBAN_CONFIG%' not found.
        if exist "examples\agents.example.yaml" (
            copy /y "examples\agents.example.yaml" "%MCP_KANBAN_CONFIG%" >nul
            echo [mcp-kanban] Created '%MCP_KANBAN_CONFIG%' from examples\agents.example.yaml.
        )
        if not exist "%MCP_KANBAN_ENV%" (
            if exist ".env.example" (
                copy /y ".env.example" "%MCP_KANBAN_ENV%" >nul
                echo [mcp-kanban] Created '%MCP_KANBAN_ENV%' from .env.example.
            )
        )
        echo.
        echo [mcp-kanban] Please edit '%MCP_KANBAN_CONFIG%' ^(set your target Git repo and agent profiles^)
        echo              and '%MCP_KANBAN_ENV%' ^(set API keys if not using auth_mode: subscription^),
        echo              then run start.bat again.
        set "EXIT_CODE=2"
        goto :finish
    )
)

rem --- Ensure virtual environment is synced ---
if not exist ".venv" (
    echo [mcp-kanban] First run detected: syncing Python environment with uv sync...
    uv sync
    if errorlevel 1 (
        set "EXIT_CODE=%ERRORLEVEL%"
        goto :finish
    )
)

set "BASE_ARGS=--config "%MCP_KANBAN_CONFIG%" --host "%MCP_KANBAN_HOST%" --port "%MCP_KANBAN_PORT%" --log-level "%MCP_KANBAN_LOG_LEVEL%""
if exist "%MCP_KANBAN_ENV%" (
    set "BASE_ARGS=%BASE_ARGS% --env "%MCP_KANBAN_ENV%""
)
if defined MCP_KANBAN_REPO (
    set "BASE_ARGS=%BASE_ARGS% --repo "%MCP_KANBAN_REPO%""
)

echo ============================================================
echo   mcp-kanban Server
echo   Web Dashboard : http://%DISPLAY_HOST%:%DISPLAY_PORT%/
echo   MCP Endpoint  : http://%DISPLAY_HOST%:%DISPLAY_PORT%/mcp
echo   Press Ctrl+C to stop
echo ============================================================

uv run mcp-kanban %BASE_ARGS% %*
set "EXIT_CODE=%ERRORLEVEL%"

:finish
if not "%EXIT_CODE%"=="0" (
    if "%IS_EXPLORER_LAUNCH%"=="1" (
        echo.
        pause
    )
)
endlocal & exit /b %EXIT_CODE%

:parse_args
if "%~1"=="" goto :eof
set "_ARG=%~1"
if /i "%_ARG%"=="-h" set "HAS_HELP=1"
if /i "%_ARG%"=="--help" set "HAS_HELP=1"
if /i "%_ARG%"=="--config" (
    set "HAS_CUSTOM_CONFIG=1"
    shift
    shift
    goto :parse_args
)
if /i "%_ARG:~0,9%"=="--config=" set "HAS_CUSTOM_CONFIG=1"
if /i "%_ARG%"=="--host" (
    if not "%~2"=="" set "DISPLAY_HOST=%~2"
    shift
    shift
    goto :parse_args
)
if /i "%_ARG:~0,7%"=="--host=" set "DISPLAY_HOST=%_ARG:~7%"
if /i "%_ARG%"=="--port" (
    if not "%~2"=="" set "DISPLAY_PORT=%~2"
    shift
    shift
    goto :parse_args
)
if /i "%_ARG:~0,7%"=="--port=" set "DISPLAY_PORT=%_ARG:~7%"
shift
goto :parse_args
