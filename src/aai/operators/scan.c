/* CPython, GIL held. Only builtin int64 and finite binary64 fields.
 * Rebuild the typed byte stream, chronological extrema and insertion index
 * directly from the actual dictionary. No digest survives the call. */
#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <structmember.h>
#include <math.h>
#include <float.h>
#include <stdint.h>
#include <string.h>

typedef struct { uint64_t bits; int n; char s[32]; } Literal;
typedef struct { char *p; Py_ssize_t n; } Output;

static void field(Output *o, char tag, const char *s, int n) {
    char *dest = o->p + o->n;
    dest[0] = tag;
    memset(dest + 1, 0, 7);
    dest[8] = (char)n;
    memcpy(dest + 9, s, n);
    o->n += 9 + n;
}
static void number(Output *o, char tag, int64_t v) {
    char text[24], *p = text + sizeof(text);
    uint64_t u = v < 0 ? 0 - (uint64_t)v : (uint64_t)v;
    do { *--p = '0' + u % 10; u /= 10; } while (u);
    if (v < 0) *--p = '-';
    field(o, tag, p, text + sizeof(text) - p);
}
static int real(Output *o, Literal *cache, PyObject *value) {
    if (PyLong_CheckExact(value)) {
        /* Event accepts exact integral features up to the FP32 limit. */
        double v = PyLong_AsDouble(value);
        if (PyErr_Occurred() || fabs(v) > FLT_MAX) return -1;
        PyObject *decimal = PyObject_Str(value);
        if (!decimal) return -1;
        Py_ssize_t n;
        const char *s = PyUnicode_AsUTF8AndSize(decimal, &n);
        if (!s || n > 40) { Py_DECREF(decimal); return -1; }
        field(o, 'J', s, (int)n);
        Py_DECREF(decimal);
        return 0;
    }
    if (!PyFloat_CheckExact(value)) return -1;
    double v = PyFloat_AS_DOUBLE(value);
    if (!isfinite(v) || fabs(v) > FLT_MAX) return -1;
    uint64_t bits;
    memcpy(&bits, &v, sizeof(bits));
    uint64_t mixed = (bits ^ (bits >> 32)) * UINT64_C(11400714819323198485);
    Literal *entry = cache + (mixed >> 52);
    if (!entry->n || entry->bits != bits) {
        char *repr = PyOS_double_to_string(v, 'r', 0, Py_DTSF_ADD_DOT_0, NULL);
        if (!repr) return -1;
        size_t n = strlen(repr);
        if (n > sizeof(entry->s)) { PyMem_Free(repr); return -1; }
        memcpy(entry->s, repr, n);
        PyMem_Free(repr);
        entry->n = (int)n;
        entry->bits = bits;
    }
    field(o, 'J', entry->s, entry->n);
    return 0;
}
static int send_block(Output *o, PyObject *update) {
    PyObject *block = PyBytes_FromStringAndSize(o->p, o->n);
    if (!block) return -1;
    PyObject *ok = PyObject_CallOneArg(update, block);
    Py_DECREF(block);
    if (!ok) return -1;
    Py_DECREF(ok);
    o->n = 0;
    return 0;
}
static PyObject *scan(PyObject *self, PyObject *args) {
    PyObject *events, *type, *ordinal, *update, *incidence;
    int n, width, size;
    if (!PyArg_ParseTuple(args, "OOOiiiOO", &events, &type, &ordinal,
                          &n, &width, &size, &update, &incidence)) return NULL;
    if ((incidence != Py_None && !PyDict_CheckExact(incidence)) ||
        !PyDict_CheckExact(events) || !PyType_Check(type) || n < 1 ||
        n > 1000000 || width < 1 || width > 256 || size < 0 || size > 64 ||
        PyDict_GET_SIZE(events) > 2000000 ||
        (size && (!PyList_CheckExact(ordinal) ||
                  PyList_GET_SIZE(ordinal) != PyDict_GET_SIZE(events)))) {
        PyErr_SetString(PyExc_ValueError, "invalid typed index"); return NULL;
    }
    /* Resolve the exact Event slots once per traversal, never assume offsets. */
    const char *names[] = {"eid","src","dst","tick","available","feature"};
    Py_ssize_t offsets[6];
    for (int i=0; i<6; i++) {
        PyObject *d = PyObject_GetAttrString(type, names[i]);
        if (!d) return NULL;
        if (!Py_IS_TYPE(d, &PyMemberDescr_Type) || PyDescr_TYPE(d) != (PyTypeObject*)type ||
            ((PyMemberDescrObject*)d)->d_member->type != Py_T_OBJECT_EX) {
            Py_DECREF(d); PyErr_SetString(PyExc_TypeError,"unexpected event slots"); return NULL;
        }
        offsets[i] = ((PyMemberDescrObject*)d)->d_member->offset;
        Py_DECREF(d);
    }
    Py_ssize_t count = PyDict_GET_SIZE(events), cols = 4 + 2 * size;
    PyObject *index = PyBytes_FromStringAndSize(NULL, n * cols * 8);
    PyObject *ids = PyBytes_FromStringAndSize(NULL, size ? 32 + 30 * count : 0);
    Output o = {PyMem_Malloc(1048576 + 16384), 0};
    Literal *cache = PyMem_Calloc(4096, sizeof(Literal));
    if (!index || !ids || !o.p || !cache) { PyErr_NoMemory(); goto reject; }
    int64_t *a = (int64_t*)PyBytes_AS_STRING(index);
    memset(a, 0xff, n * cols * 8);
    Output od = {PyBytes_AS_STRING(ids), 0};
    if (size) number(&od, 'L', count);
    number(&o, 'U', 2); number(&o, 'L', count);
    Py_ssize_t pos=0, j=0;
    int64_t maxt=INT64_MIN, maxa=INT64_MIN;
    PyObject *k, *event;
    while (PyDict_Next(events,&pos,&k,&event)) {
        if (j>=count || !PyLong_CheckExact(k) ||
            !Py_IS_TYPE(event,(PyTypeObject*)type)) goto reject;
        int64_t f[5];
        number(&o, 'L', 6);
        for (int i=0; i<5; i++) {
            PyObject *v = *(PyObject**)((char*)event+offsets[i]);
            if (!v || !PyLong_CheckExact(v)) goto reject;
            f[i]=PyLong_AsLongLong(v);
            if (PyErr_Occurred()) goto reject;
            number(&o,'J',f[i]);
        }
        if (f[0]<=0 || PyLong_AsLongLong(k)!=f[0] ||
            f[1]<0 || f[1]>=n || f[2]<0 || f[2]>=n || f[4]<f[3]) goto reject;
        if (size) {
            if (j>=PyList_GET_SIZE(ordinal)) goto reject;
            PyObject *v=PyList_GET_ITEM(ordinal,j);
            if (!PyLong_CheckExact(v) || PyLong_AsLongLong(v)!=f[0]) goto reject;
            number(&od,'J',f[0]);
        }
        if (maxt<f[3]) maxt=f[3];
        if (maxa<f[4]) maxa=f[4];
        for (int r=0; r<2; r++) {
            int64_t *row=a+cols*f[1+r];
            if (incidence != Py_None) {
                PyObject *node = *(PyObject**)((char*)event+offsets[1+r]);
                PyObject *ids_for_owner = PyDict_GetItemWithError(incidence, node);
                if (PyErr_Occurred() || (ids_for_owner && (!PyList_CheckExact(ids_for_owner)
                       || PyList_Append(ids_for_owner, k) < 0))) goto reject;
            }
            row[r]=f[0]; row[2+r]=f[3];
            if (size) {
                memmove(row+6,row+4,(size-1)*16);
                row[4]=j; row[5]=f[2-r];
            }
        }
        PyObject *features=*(PyObject**)((char*)event+offsets[5]);
        if (!features || !PyTuple_CheckExact(features) ||
            PyTuple_GET_SIZE(features)!=width) goto reject;
        number(&o, 'L', width);
        for (int i=0; i<width; i++)
            if (real(&o,cache,PyTuple_GET_ITEM(features,i))) goto reject;
        if (o.n>=1048576 && send_block(&o,update)) goto reject;
        j++;
    }
    if (j!=count || PyDict_GET_SIZE(events)!=count) goto reject;
    if (count) {
        number(&o,'U',2); number(&o,'J',maxt); number(&o,'J',maxa);
    } else field(&o,'J',"null",4);
    if (send_block(&o,update)) goto reject;
    PyMem_Free(cache); PyMem_Free(o.p);
    PyObject *words = PyBytes_FromStringAndSize(od.p, od.n);
    Py_DECREF(ids);
    if (!words) { Py_DECREF(index); return NULL; }
    return Py_BuildValue("NNLL",index,words,(long long)maxt,(long long)maxa);
reject:
    PyMem_Free(cache); PyMem_Free(o.p);
    Py_XDECREF(index); Py_XDECREF(ids);
    if (!PyErr_Occurred()) PyErr_SetString(PyExc_ValueError,"invalid live history or ordinal");
    return NULL;
}
static PyMethodDef methods[] = {{"scan", scan, METH_VARARGS, NULL}, {NULL}};
static struct PyModuleDef module = {PyModuleDef_HEAD_INIT,"_aai_scan",NULL,-1,methods};
PyMODINIT_FUNC PyInit__aai_scan(void) { return PyModule_Create(&module); }
