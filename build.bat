@echo off
setlocal

where cl >nul 2>nul
if errorlevel 1 (
    set "VCVARS="
    for /f "usebackq tokens=*" %%i in (`"%ProgramFiles(x86)%\Microsoft Visual Studio\Installer\vswhere.exe" -latest -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationPath 2^>nul`) do (
        set "VCVARS=%%i\VC\Auxiliary\Build\vcvars64.bat"
    )
    if defined VCVARS (
        call "%VCVARS%" >nul
    ) else (
        echo [ERROR] MSVC compiler ^(cl.exe^) not found. Run from x64 Native Tools Command Prompt for VS.
        exit /b 1
    )
)

if not exist out mkdir out

if exist src\archive.cpp (
    echo [BUILD] archive.exe
    cl /nologo /std:c++17 /EHsc /O2 /W4 /Icommon /Fo:out\ src\archive.cpp /Fe:out\archive.exe
    if errorlevel 1 exit /b 1
)

if exist src\broker.cpp (
    echo [BUILD] broker.exe
    cl /nologo /std:c++17 /EHsc /O2 /W4 /Icommon /Fo:out\ src\broker.cpp Ws2_32.lib Psapi.lib /Fe:out\broker.exe
    if errorlevel 1 exit /b 1
)

if exist src\client.cpp (
    echo [BUILD] client.exe
    cl /nologo /std:c++17 /EHsc /O2 /W4 /Icommon /Fo:out\ src\client.cpp Ws2_32.lib /Fe:out\client.exe
    if errorlevel 1 exit /b 1
)

echo [BUILD] Done. Output in out\
endlocal
