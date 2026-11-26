// Package sys is the operating system layer of the port: the file
// descriptor type, the errno values, and the socket calls, with one
// implementation per system, so that the code above it is the same on
// every system.
//
//   - On Unix the functions are the system calls of golang.org/x/sys/unix,
//     unchanged, and the errno values are the system's.
//   - On Windows they call Winsock. A Winsock error (WSAE...) is translated
//     to the errno value the Unix code expects; the errno values are
//     those of the C
//     runtime's errno.h (UCRT, as MSVC and MinGW-w64 define them), so that
//     the errno the C API reports is the one a C program compares with.
//
// The names are those of golang.org/x/sys/unix, so that ported code reads
// as before with sys. in place of unix.. Only what the port needs is here.
package sys
