<?php

namespace Azizdev\MicroRabbit\Models;

use Illuminate\Database\Eloquent\Model;

class MicroOutbox extends Model
{
    protected $table = 'micro_outbox';

    protected $guarded = [];

    protected $casts = [
        'payload' => 'array',
    ];
}
